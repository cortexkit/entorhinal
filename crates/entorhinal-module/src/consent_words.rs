//! Optional display text is kept apart from the plan that an answer authorizes.

use cortexkit_causes::{Phrase, Text};
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;

#[cfg(test)]
#[path = "consent_words_tests.rs"]
mod tests;

pub(super) const CAPABILITY: &str = "card-words/v1";
pub(super) const ACCEPTS: &str = "card.words";
pub(super) const MAX_WORDS: usize = 262_144;

#[derive(Clone, Debug)]
pub(super) struct ConsumerWords {
    pub section: Value,
    pub picks: Map<String, Value>,
}

pub(super) type Consumers = BTreeMap<String, ConsumerWords>;

/// English and its phrase share the inputs. Do not truncate a name to fit a
/// phrase: if the English name cannot be carried exactly, keep the whole card
/// in English instead.
pub(super) struct CardText {
    pub english: String,
    pub words: Value,
}

impl CardText {
    pub fn phrase(english: impl Into<String>, code: &str, values: Value) -> Self {
        Self {
            english: english.into(),
            words: json!({"code":code,"values":values}),
        }
    }

    pub fn literal(english: impl Into<String>, code: &str) -> Self {
        Self {
            english: english.into(),
            words: json!({"code":code}),
        }
    }

    pub fn join(join: &str, separator: &str, parts: Vec<Self>) -> Self {
        let english = parts
            .iter()
            .map(|text| text.english.as_str())
            .collect::<Vec<_>>()
            .join(separator);
        let of = parts.into_iter().map(|text| text.words).collect::<Vec<_>>();
        Self {
            english,
            words: json!({"join":join,"of":of}),
        }
    }

    pub fn valid(&self) -> bool {
        Text::from_json(&self.words).is_ok()
    }
}

pub(super) struct Filing {
    pub english: Value,
    pub words: Option<Value>,
}

impl Filing {
    pub(super) fn localized(&self) -> Option<Value> {
        let words = self.words.as_ref().filter(|words| is_small(words))?;
        let mut card = self.english.clone();
        card["words"] = words.clone();
        super::consent::check_catalog_card_size(&card)
            .ok()
            .map(|()| card)
    }
}

pub(super) fn catalog_label(
    check: &entorhinal_core::catalog_agent::ConsumerCheck,
) -> Option<CardText> {
    use entorhinal_catalog::Kind;
    let name = check
        .display_name
        .as_deref()
        .filter(|name| !name.trim().is_empty())
        .unwrap_or(&check.module_id);
    let mut kinds: Vec<_> = check
        .kinds
        .iter()
        .filter_map(|kind| {
            Some(match kind {
                Kind::Ability => ("Abilities", "ability"),
                Kind::Flow => ("Automations", "flow"),
                Kind::MemoryProfile => ("Memory profiles", "memory_profile"),
                Kind::Persona => ("Personas", "persona"),
                Kind::Plugin => ("Plugins", "plugin"),
                Kind::Role => ("Roles", "role"),
                Kind::Skill => ("Skills", "skill"),
                Kind::Theme => return None,
            })
        })
        .collect();
    kinds.sort_unstable();
    kinds.dedup();
    let label = match kinds.as_slice() {
        [] => return None,
        // The part that runs automations has the same name as what it runs.
        [(english, kind)] if *english == name => {
            CardText::phrase(name, "catalog_kind", json!({"kind":kind}))
        }
        [(english, kind)] => CardText::phrase(
            format!("{english} ({name})"),
            "catalog_module_kind",
            json!({"kind":kind,"name":name}),
        ),
        _ => {
            let parts = std::iter::once(CardText {
                english: name.into(),
                words: json!({"written":name}),
            })
            .chain(kinds.into_iter().map(|(english, kind)| {
                CardText::phrase(english, "catalog_kind", json!({"kind":kind}))
            }))
            .collect();
            CardText::join("dots", " · ", parts)
        }
    };
    Some(label)
}

/// Each publisher that CortexKit doesn't vouch for, by its scope and the start
/// of its key's fingerprint, with its packages in this installation.
pub(super) fn outside_publishers(
    packages: &[entorhinal_core::catalog_agent::PreparedPackage],
) -> Vec<String> {
    let mut publishers = BTreeMap::<String, Vec<String>>::new();
    for package in packages.iter().filter(|package| !package.root_certified) {
        if let Some(source) = package.pin.source.catalog() {
            let name = &package.pin.name;
            let scope = name
                .split_once('/')
                .map_or(name.as_str(), |(scope, _)| scope);
            let key: String = source.publisher_fingerprint.chars().take(12).collect();
            publishers
                .entry(format!("{scope} · {key}"))
                .or_default()
                .push(format!("{name} {}", package.pin.version));
        }
    }
    publishers
        .into_iter()
        .map(|(publisher, packages)| format!("{publisher}\n{}", packages.join("\n")))
        .collect()
}

pub(super) fn github_facts(
    packages: &[entorhinal_core::catalog_agent::PreparedPackage],
) -> impl Iterator<Item = (CardText, CardText)> + '_ {
    packages.iter().filter_map(|package| {
        let pin = &package.pin;
        let skill = pin.source.github()?;
        let commit: String = pin.version.chars().take(12).collect();
        let (repository, name, hash) = (&skill.repository, &skill.skill, &skill.content_sha256);
        let name_line = format!("{repository} — {name}");
        let parts = vec![
            CardText {
                words: json!({"written":name_line}),
                english: name_line,
            },
            CardText::phrase(
                format!("Commit: {commit}"),
                "github_skill_commit",
                json!({"commit":commit}),
            ),
            CardText::phrase(
                format!("SHA-256: {hash}"),
                "github_skill_hash",
                json!({"hash":hash}),
            ),
            CardText::literal(
                "From GitHub. CortexKit doesn't check it and can't take it back.",
                "github_skill_not_checked",
            ),
        ];
        Some((
            CardText::literal("GitHub skill (Fonsos and Projects)", "github_skill_label"),
            CardText::join("lines", "\n", parts),
        ))
    })
}

fn is_small(words: &Value) -> bool {
    serde_json::to_vec(words).is_ok_and(|bytes| bytes.len() <= MAX_WORDS)
}

fn keys(words: &Map<String, Value>, allowed: &[&str]) -> bool {
    words.keys().all(|key| allowed.contains(&key.as_str()))
}

// Text checks the shared grammar and value limits. Producers also need a
// closed shape (the shared reader intentionally ignores extension members).
fn closed_text(value: &Value) -> bool {
    let Some(fields) = value.as_object() else {
        return value == "as_written";
    };
    if fields.contains_key("code") {
        keys(fields, &["code", "module", "values"])
    } else if fields.contains_key("written") {
        keys(fields, &["written"])
    } else {
        keys(fields, &["join", "of"])
            && value["of"]
                .as_array()
                .is_some_and(|parts| parts.iter().all(closed_text))
    }
}

fn known_joins(text: &Text, joins: &[&str]) -> bool {
    match text {
        Text::Joined { join, of } => {
            joins.contains(&join.as_str()) && of.iter().all(|part| known_joins(part, joins))
        }
        _ => true,
    }
}

fn namespace(value: &mut Value, module: &str) {
    if value.get("code").is_some() {
        value["module"] = json!(module);
    } else if let Some(parts) = value.get_mut("of").and_then(Value::as_array_mut) {
        for part in parts {
            namespace(part, module);
        }
    }
}

fn consumer_text(mut value: Value, module: &str, joins: &[&str]) -> Option<Value> {
    let text = Text::from_json(&value).ok()?;
    if !closed_text(&value)
        || !known_joins(&text, joins)
        || text
            .phrases()
            .any(|phrase| phrase.module.as_deref().is_some_and(|m| m != module))
    {
        return None;
    }
    namespace(&mut value, module);
    Some(value)
}

const ALL_JOINS: &[&str] = &[
    "sentences",
    "paragraphs",
    "dots",
    "commas",
    "semicolons",
    "lines",
];

fn filed(texts: &Value, field: &str) -> bool {
    texts[field].as_str().is_some_and(|text| !text.is_empty())
}

fn matching_fields(
    english: &Value,
    mut words: Map<String, Value>,
    fields: &[&str],
    module: &str,
) -> Option<Map<String, Value>> {
    let mut matched = Map::new();
    for &field in fields {
        if filed(english, field) {
            matched.insert(
                field.into(),
                consumer_text(words.remove(field)?, module, ALL_JOINS)?,
            );
        }
    }
    words.is_empty().then_some(matched)
}

fn pick_words(section: &Value, words: Value, module: &str) -> Option<Value> {
    if !is_small(&words) {
        return None;
    }
    let mut words = words.as_object()?.clone();
    let mut supplied_rows = words.remove("rows");
    let mut result = matching_fields(section, words, &["label", "item_noun"], module)?;
    let mut rows = Map::new();
    for row in section["options"].as_array()? {
        let id = row["id"].as_str()?;
        let fields = &["label", "name", "detail"];
        let values = if let Some(supplied) = &mut supplied_rows {
            let values = supplied.as_object_mut()?.remove(id)?;
            matching_fields(row, values.as_object()?.clone(), fields, module)?
        } else {
            fields
                .iter()
                .filter(|field| filed(row, field))
                .map(|&field| (field.into(), json!("as_written")))
                .collect()
        };
        if !values.is_empty() && rows.insert(id.into(), Value::Object(values)).is_some() {
            return None;
        }
    }
    if supplied_rows.is_some_and(|rows| !rows.as_object().is_some_and(Map::is_empty)) {
        return None;
    }
    if !rows.is_empty() {
        result.insert("rows".into(), Value::Object(rows));
    }
    Some(Value::Object(result))
}

/// Separate display metadata before any consumer reply is validated or hashed
/// as a plan. Invalid or incomplete metadata never invalidates the plan.
pub(super) fn take_consumer_words(
    reply: &mut Value,
    module: &str,
    accepted: bool,
) -> Option<ConsumerWords> {
    let reply = reply.as_object_mut()?;
    let section = reply.remove("card_section_words");
    let mut picks = Map::new();
    let mut complete = accepted
        && Text::Phrase(Phrase::new("section").with_module(module))
            .check()
            .is_ok();
    for pick in reply
        .get_mut("card_picks")
        .and_then(|picks| picks.get_mut("sections"))
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
    {
        let words = pick
            .as_object_mut()
            .and_then(|fields| fields.remove("words"));
        if complete {
            complete = pick["key"]
                .as_str()
                .zip(words)
                .and_then(|(key, words)| pick_words(pick, words, module).map(|words| (key, words)))
                .is_some_and(|(key, words)| picks.insert(key.into(), words).is_none());
        }
    }
    let section = section.filter(|words| complete && is_small(words))?;
    if !reply
        .get("card_section")
        .and_then(Value::as_str)
        .is_some_and(|text| !text.trim().is_empty())
        || !matches!(section["join"].as_str(), Some("lines" | "paragraphs"))
    {
        return None;
    }
    Some(ConsumerWords {
        section: consumer_text(section, module, &["lines", "paragraphs"])?,
        picks,
    })
}
