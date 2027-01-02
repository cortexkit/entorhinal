use super::{error, HandlerError};
use crate::catalog_network::RegistryClient;
use entorhinal_catalog::{defaults::is_display_text, is_hex, names, semver::Version, theme};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Browse {
    query: Option<String>,
    cursor: Option<String>,
    limit: Option<u16>,
}

impl Browse {
    pub(super) fn path(&self) -> Result<String, HandlerError> {
        if self.query.as_ref().is_some_and(|s| s.len() > 256)
            || self.cursor.as_deref().is_some_and(|s| !valid_cursor(s))
            || self.limit.is_some_and(|n| !(1..=50).contains(&n))
        {
            return Err(error(
                "invalid_params",
                "Use a short search, a saved cursor, and a limit from 1 to 50.",
            ));
        }
        let mut url = reqwest::Url::parse("https://catalog.invalid/v1/themes").expect("static URL");
        {
            let mut query = url.query_pairs_mut();
            if let Some(q) = &self.query {
                query.append_pair("q", q);
            }
            if let Some(n) = self.limit {
                query.append_pair("limit", &n.to_string());
            }
            if let Some(c) = &self.cursor {
                query.append_pair("cursor", c);
            }
        }
        Ok(url
            .query()
            .filter(|q| !q.is_empty())
            .map_or_else(|| "v1/themes".into(), |query| format!("v1/themes?{query}")))
    }
}

fn valid_cursor(s: &str) -> bool {
    !s.is_empty() && s.len() <= 4096 && s.bytes().all(|c| c.is_ascii_graphic())
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct Publisher {
    pub scope: String,
    pub first_party: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct Fork {
    pub name: String,
    pub version: String,
}

impl Fork {
    pub(super) fn valid(&self) -> bool {
        names::map_name(&self.name).is_ok_and(|n| n.canonical == self.name)
            && valid_version(&self.version)
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum MaybeFork {
    Fork(Fork),
    Invalid(serde::de::IgnoredAny),
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum Pattern {
    Wasm,
    Js,
}

#[derive(Deserialize)]
pub(super) struct WireRow {
    name: String,
    version: String,
    title: String,
    summary: String,
    forked_from: Option<MaybeFork>,
    pattern: Option<serde_json::Value>,
    publisher: Publisher,
    modes: Vec<theme::Mode>,
    previews: Previews,
}

#[derive(Deserialize)]
struct Previews {
    light: Option<theme::Preview>,
    dark: Option<theme::Preview>,
}

#[derive(Serialize)]
pub(super) struct AvailableRow {
    pub name: String,
    version: String,
    title: String,
    summary: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    forked_from: Option<Fork>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pattern: Option<Pattern>,
    publisher: Publisher,
    modes: Vec<theme::Mode>,
    previews: BTreeMap<theme::Mode, theme::Preview>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub installed: Option<VersionOnly>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct VersionOnly {
    pub version: String,
}

pub(super) fn name(text: &str) -> Result<names::MappedName, HandlerError> {
    names::map_name(text)
        .ok()
        .filter(|n| n.canonical == text && n.name.starts_with("theme-"))
        .ok_or_else(|| {
            error(
                "invalid_params",
                "Use a theme name like @publisher/theme-example.",
            )
        })
}

pub(super) fn valid_version(version: &str) -> bool {
    version.len() <= entorhinal_catalog::record::PACKAGE_VERSION_MAX_BYTES
        && version.parse::<Version>().is_ok()
}

fn row(raw: WireRow) -> Option<AvailableRow> {
    let mapped = name(&raw.name).ok()?;
    if !valid_version(&raw.version)
        || !is_display_text(&raw.title, 64)
        || theme::has_address(&raw.title)
        || !is_display_text(&raw.summary, 1000)
        || theme::has_address(&raw.summary)
        || raw.publisher.scope != mapped.scope
    {
        return None;
    }
    let previews: BTreeMap<_, _> = [
        (theme::Mode::Light, raw.previews.light),
        (theme::Mode::Dark, raw.previews.dark),
    ]
    .into_iter()
    .filter_map(|(mode, value)| value.map(|preview| (mode, preview)))
    .collect();
    let modes: BTreeSet<_> = raw.modes.iter().copied().collect();
    if modes.is_empty()
        || modes.len() != raw.modes.len()
        || !modes.into_iter().eq(previews.keys().copied())
        || previews
            .values()
            .any(|p| !is_hex(&p.sha256, 64) || !(33..=theme::PREVIEW_BYTES).contains(&p.bytes))
    {
        return None;
    }
    Some(AvailableRow {
        name: raw.name,
        version: raw.version,
        title: raw.title,
        summary: raw.summary,
        forked_from: match raw.forked_from {
            Some(MaybeFork::Fork(fork)) if fork.valid() => Some(fork),
            _ => None,
        },
        pattern: raw
            .pattern
            .and_then(|value| serde_json::from_value(value).ok()),
        publisher: raw.publisher,
        modes: raw.modes,
        previews,
        installed: None,
    })
}

#[derive(Deserialize)]
#[serde(untagged)]
enum MaybeRow {
    Row(Box<WireRow>),
    Skipped(serde::de::IgnoredAny),
}

#[derive(Deserialize)]
struct Page {
    schema: String,
    themes: Vec<MaybeRow>,
    cursor: Option<String>,
}

fn bad_reply() -> HandlerError {
    error(
        "theme_package_broken",
        "The catalog sent unreadable information about themes.",
    )
}

pub(super) fn parse_page(
    bytes: &[u8],
) -> Result<(Vec<AvailableRow>, Option<String>, usize), HandlerError> {
    let raw: Page = serde_json::from_slice(bytes).map_err(|_| bad_reply())?;
    if raw.schema != "ck-catalog-themes/v1"
        || raw.cursor.as_deref().is_some_and(|s| !valid_cursor(s))
    {
        return Err(bad_reply());
    }
    let total = raw.themes.len();
    let rows: Vec<_> = raw
        .themes
        .into_iter()
        .filter_map(|item| match item {
            MaybeRow::Row(raw) => row(*raw),
            MaybeRow::Skipped(_) => None,
        })
        .collect();
    let skipped = total - rows.len();
    Ok((rows, raw.cursor, skipped))
}

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Look {
    Waiting,
    Listed,
    Refused,
}

#[derive(Deserialize, Serialize)]
pub(super) struct LookRow {
    version: String,
    look: Look,
    reason: Option<String>,
}

pub(super) async fn looks(
    client: &RegistryClient,
    name: &names::MappedName,
) -> Result<Vec<LookRow>, HandlerError> {
    #[derive(Deserialize)]
    struct Reply {
        versions: Vec<LookRow>,
    }
    let path = format!("v1/themes/{}/{}", name.scope, name.name);
    let Some(bytes) = client
        .fetch_theme(&path, false)
        .await
        .map_err(super::network)?
    else {
        return Ok(Vec::new());
    };
    let Reply { versions } = serde_json::from_slice(&bytes).map_err(|_| bad_reply())?;
    let mut seen = BTreeSet::new();
    if versions
        .iter()
        .any(|v| !valid_version(&v.version) || !seen.insert(&v.version))
    {
        return Err(bad_reply());
    }
    Ok(versions)
}

pub(super) fn listed(looks: &[LookRow]) -> Option<&str> {
    looks
        .iter()
        .filter(|row| row.look == Look::Listed)
        .max_by_key(|row| {
            row.version
                .parse::<Version>()
                .expect("validated look version")
        })
        .map(|row| row.version.as_str())
}
