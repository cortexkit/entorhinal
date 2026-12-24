use std::collections::BTreeSet;

use entorhinal_catalog::{jcs, sha256_hex};
use serde::{de::IgnoredAny, Deserialize, Deserializer, Serialize};
use serde_json::{json, Value};

use crate::{agent::consent::RecordedSettlement, RegistryError};

/// The most packages one review pick section can name.
const MAX_SECTION_PACKAGES: usize = 16;

/// Keep the original value alongside the digest returned to the card server.
/// The typed view is only for validation; it never replaces the consumer value.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CardPicks {
    pub card_picks: Value,
    pub picks_digest: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Shape {
    sections: Vec<Section>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Section {
    key: String,
    kind: String,
    label: String,
    #[serde(default, deserialize_with = "optional_token")]
    provider_module: Option<String>,
    #[serde(default, deserialize_with = "optional_token")]
    reads: Option<String>,
    min: usize,
    max: usize,
    options: Vec<Pick>,
    /// Checked on the raw value in `CardPicks::read`, so that every bad note
    /// is refused with field `note`; declared here only so the strict reader
    /// accepts the member.
    #[serde(default, rename = "note")]
    _note: Option<IgnoredAny>,
    /// Checked on the raw value in `CardPicks::read`, so that every bad list
    /// is refused with field `preselected`; declared here only so the strict
    /// reader accepts the member.
    #[serde(default, rename = "preselected")]
    _preselected: Option<IgnoredAny>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Pick {
    id: String,
    label: String,
}

fn optional_token<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
    String::deserialize(deserializer).map(Some)
}

fn token(text: &str) -> bool {
    (1..=64).contains(&text.len())
        && text.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-' | b'.')
        })
}

/// Pick labels and notes follow the catalog display-text rule. Their byte
/// limit is checked separately so that long text is refused as too large.
fn label(text: &str) -> bool {
    entorhinal_catalog::defaults::is_display_text(text, usize::MAX)
}

fn too_long(value: &Value) -> bool {
    value.as_str().is_some_and(|text| text.len() > 200)
}

/// Whether `ids` is a non-empty list of at most `section.max` offered ids,
/// each once and in the order of `section.options`.
fn preselected_from(ids: &Value, section: &Section) -> bool {
    // The search for each id resumes after the option the previous id matched,
    // so a repeated or out-of-order id is never found.
    let mut options = section.options.iter();
    ids.as_array().is_some_and(|ids| {
        !ids.is_empty()
            && ids.len() <= section.max
            && ids.iter().all(|id| {
                id.as_str()
                    .is_some_and(|id| options.any(|option| option.id == id))
            })
    })
}

fn object_shape(value: &Value) -> bool {
    value.is_object()
        && value["sections"].as_array().is_some_and(|sections| {
            !sections.is_empty()
                && sections.iter().all(|section| {
                    section.is_object()
                        && section["options"].as_array().is_some_and(|options| {
                            !options.is_empty() && options.iter().all(Value::is_object)
                        })
                })
        })
}

fn violation(field: &str) -> RegistryError {
    RegistryError::Domain {
        code: "consumer_contract_violation".into(),
        message: "consumer returned invalid card_picks".into(),
        detail: Some(json!({"field":field})),
    }
}

/// One `{package, version}` object with both members as text.
fn package_pin(row: &Value) -> Option<(&str, &str)> {
    Some((row.get("package")?.as_str()?, row.get("version")?.as_str()?))
}

fn too_large(field: &str) -> RegistryError {
    RegistryError::Domain {
        code: "card_picks_too_large".into(),
        message: "consumer card_picks exceed the install-card limits".into(),
        detail: Some(json!({"field":field})),
    }
}

impl CardPicks {
    /// Reads the picks of a check that goes onto a Cingulate consent card.
    /// Cingulate's card decoder accepts no section member beyond the ones in
    /// `Section`, so a section `note` or `preselected` is refused here.
    pub fn from_check(value: &Value) -> Result<Self, RegistryError> {
        Self::read(value, false)
    }

    /// Reads the picks of an install review v2 check, whose sections may carry
    /// a plain-text `note` held to the same rules as a section label, and a
    /// `preselected` list of the option ids an app ticks when it opens the
    /// review. Only submitted selections pick anything.
    ///
    /// A section may also say which packages it is about (see
    /// [`Self::section_packages`]). Those members are checked and then left
    /// out: neither the kept `card_picks` nor `picks_digest` has them.
    pub fn from_review_check(value: &Value) -> Result<Self, RegistryError> {
        let mut picks = value.clone();
        for section in picks
            .get_mut("sections")
            .and_then(Value::as_array_mut)
            .into_iter()
            .flatten()
        {
            Self::section_packages(section)?;
            if let Some(members) = section.as_object_mut() {
                for member in ["package", "version", "packages"] {
                    members.remove(member);
                }
            }
        }
        Self::read(&picks, true)
    }

    /// The `(package, version)` pairs that a review pick section is about: the
    /// one in `package` and `version`, the 2 to 16 in `packages`, or none. A
    /// section has one form or the other, and `packages` is sorted by package
    /// name with each name once.
    pub fn section_packages(section: &Value) -> Result<Vec<(&str, &str)>, RegistryError> {
        let single = section.get("package").is_some() || section.get("version").is_some();
        let Some(rows) = section.get("packages") else {
            return if single {
                package_pin(section)
                    .map(|pin| vec![pin])
                    .ok_or_else(|| violation("package"))
            } else {
                Ok(vec![])
            };
        };
        rows.as_array()
            .filter(|rows| !single && (2..=MAX_SECTION_PACKAGES).contains(&rows.len()))
            .and_then(|rows| {
                rows.iter()
                    .map(|row| {
                        package_pin(row).filter(|_| row.as_object().is_some_and(|m| m.len() == 2))
                    })
                    .collect::<Option<Vec<_>>>()
            })
            .filter(|pins| pins.windows(2).all(|pair| pair[0].0 < pair[1].0))
            .ok_or_else(|| violation("packages"))
    }

    fn read(value: &Value, review: bool) -> Result<Self, RegistryError> {
        let invalid = || violation("card_picks");
        let serialized = serde_json::to_vec(value).map_err(|_| invalid())?;
        let mut options = 0;
        if serialized.len() > 256 * 1024
            || value["sections"].as_array().is_some_and(|sections| {
                sections.len() > 16
                    || sections.iter().any(|section| {
                        too_long(&section["label"])
                            || too_long(&section["reads"])
                            || section["options"].as_array().is_some_and(|picks| {
                                options += picks.len();
                                options > 500 || picks.iter().any(|pick| too_long(&pick["label"]))
                            })
                    })
            })
        {
            return Err(too_large("card_picks"));
        }
        for note in value["sections"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|section| section.get("note"))
        {
            // Same order as a label: the length limit is checked first.
            if !review {
                return Err(violation("note"));
            }
            if too_long(note) {
                return Err(too_large("note"));
            }
            if !note.as_str().is_some_and(label) {
                return Err(violation("note"));
            }
        }
        if !review
            && value["sections"].as_array().is_some_and(|sections| {
                sections
                    .iter()
                    .any(|section| section.get("preselected").is_some())
            })
        {
            return Err(violation("preselected"));
        }
        if !object_shape(value) {
            return Err(invalid());
        }
        let shape: Shape = serde_json::from_value(value.clone()).map_err(|_| invalid())?;
        let mut sections = BTreeSet::new();
        if shape.sections.iter().any(|section| {
            let mut ids = BTreeSet::new();
            !token(&section.key)
                || !sections.insert(&section.key)
                || !token(&section.kind)
                || !label(&section.label)
                || !section.provider_module.as_deref().is_none_or(token)
                || !section.reads.as_deref().is_none_or(token)
                || section.min > section.max
                || section.max > section.options.len()
                || section
                    .options
                    .iter()
                    .any(|pick| !token(&pick.id) || !ids.insert(&pick.id) || !label(&pick.label))
        }) {
            return Err(invalid());
        }
        // Checked last because the rules compare against `max` and `options`.
        let raw = value["sections"].as_array().into_iter().flatten();
        if raw.zip(&shape.sections).any(|(raw, section)| {
            raw.get("preselected")
                .is_some_and(|ids| !preselected_from(ids, section))
        }) {
            return Err(violation("preselected"));
        }
        let canonical = jcs::to_string(value).map_err(|_| invalid())?;
        Ok(Self {
            card_picks: value.clone(),
            picks_digest: sha256_hex(canonical.as_bytes()),
        })
    }

    /// Validate the stored Cingulate record, whether it arrived via await, get
    /// or the answer feed. Cingulate retains only the card digest, not a second
    /// copy of the value echoed by the app.
    pub fn verify<'a>(&self, answer: &'a RecordedSettlement) -> Result<&'a Value, RegistryError> {
        if answer
            .picks
            .as_deref()
            .and_then(|picks| picks.presence.as_deref())
            != Some("verified")
        {
            return Err(crate::mutations::domain(
                "presence_required",
                "installation requires a verified presence check",
            ));
        }
        self.verify_recorded_selections(answer)
    }

    pub(super) fn verify_recorded_selections<'a>(
        &self,
        answer: &'a RecordedSettlement,
    ) -> Result<&'a Value, RegistryError> {
        let answer = answer.picks.as_deref().ok_or_else(|| {
            crate::mutations::domain("card_changed", "missing approved card picks")
        })?;
        if answer.picks_digest.as_deref() != Some(self.picks_digest.as_str()) {
            return Err(crate::mutations::domain(
                "card_changed",
                "the approved card does not match the stored picks digest",
            ));
        }
        self.verify_selections(answer.selections.as_ref())
    }

    pub fn verify_selections<'a>(
        &self,
        selections: Option<&'a Value>,
    ) -> Result<&'a Value, RegistryError> {
        let shape: Shape = serde_json::from_value(self.card_picks.clone())
            .map_err(|_| crate::mutations::domain("card_changed", "invalid stored card picks"))?;
        let invalid = |section: &str| RegistryError::Domain {
            code: "pick_invalid".into(),
            message: "selection does not match the offered picks".into(),
            detail: Some(json!({"section":section})),
        };
        let selected_value = selections
            .filter(|value| value.is_object())
            .ok_or_else(|| invalid(shape.sections.first().map_or("", |s| s.key.as_str())))?;
        let selections = selected_value
            .as_object()
            .expect("validated selection object");
        for section in &shape.sections {
            let selected = selections
                .get(&section.key)
                .and_then(Value::as_array)
                .ok_or_else(|| invalid(&section.key))?;
            let offered: BTreeSet<_> = section.options.iter().map(|p| p.id.as_str()).collect();
            let mut seen = BTreeSet::new();
            if !(section.min..=section.max).contains(&selected.len())
                || !selected.iter().all(|id| {
                    id.as_str()
                        .is_some_and(|id| offered.contains(id) && seen.insert(id))
                })
            {
                return Err(invalid(&section.key));
            }
        }
        if let Some(extra) = selections
            .keys()
            .filter(|key| !shape.sections.iter().any(|section| &section.key == *key))
            .min()
        {
            return Err(invalid(extra));
        }
        Ok(selected_value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOTE: &str = "Fonsos that already use it keep their access.";

    fn picks() -> Value {
        json!({"sections":[{"key":"alfonsos","kind":"alfonso",
            "label":"Give more Fonsos access to Linear?","min":0,"max":1,
            "options":[{"id":"agent_0000000000000001","label":"Ada"}]}]})
    }

    fn with_note(note: Value) -> Value {
        let mut value = picks();
        value["sections"][0]["note"] = note;
        value
    }

    fn refusal(result: Result<CardPicks, RegistryError>) -> (String, Option<Value>) {
        match result {
            Err(RegistryError::Domain { code, detail, .. }) => (code, detail),
            other => panic!("expected a domain refusal, got {other:?}"),
        }
    }

    #[test]
    fn review_pick_note_is_kept_unchanged_and_covered_by_the_picks_digest() {
        let value = with_note(json!(NOTE));
        let read = CardPicks::from_review_check(&value).unwrap();
        assert_eq!(read.card_picks, value);
        assert_eq!(
            read.picks_digest,
            sha256_hex(jcs::to_string(&value).unwrap().as_bytes())
        );
        let without = CardPicks::from_review_check(&picks()).unwrap();
        assert_eq!(without.card_picks, picks());
        assert_ne!(read.picks_digest, without.picks_digest);
        // Stored review picks with a note still check the app's selections.
        let selections = json!({"alfonsos":["agent_0000000000000001"]});
        assert_eq!(
            read.verify_selections(Some(&selections)).unwrap(),
            &selections
        );
    }

    #[test]
    fn review_pick_note_is_refused_by_the_label_rules_with_field_note() {
        let label_refusal = |label: &str| {
            let mut value = picks();
            value["sections"][0]["label"] = json!(label);
            refusal(CardPicks::from_review_check(&value))
        };
        let invalid = (
            "consumer_contract_violation".to_owned(),
            Some(json!({"field":"note"})),
        );
        for text in [
            "Keep\u{0007}access",
            "Keep\naccess",
            "",
            " Keep access",
            "Keep access ",
            // Line separator and right-to-left override, as in catalog
            // display text.
            "Keep\u{2028}access",
            "Keep\u{202E}access",
        ] {
            let (code, detail) = label_refusal(text);
            assert_eq!(code, invalid.0, "{text:?}");
            assert_eq!(detail, Some(json!({"field":"card_picks"})), "{text:?}");
            let note = refusal(CardPicks::from_review_check(&with_note(json!(text))));
            assert_eq!(note, invalid, "{text:?}");
        }
        for value in [Value::Null, json!(7), json!([NOTE])] {
            let note = refusal(CardPicks::from_review_check(&with_note(value.clone())));
            assert_eq!(note, invalid, "{value}");
        }
        let long = "é".repeat(101);
        assert_eq!(label_refusal(&long).0, "card_picks_too_large");
        assert_eq!(
            refusal(CardPicks::from_review_check(&with_note(json!(long)))),
            (
                "card_picks_too_large".to_owned(),
                Some(json!({"field":"note"}))
            )
        );
        // Exactly 200 bytes is within the label limit.
        let edge = "é".repeat(100);
        CardPicks::from_review_check(&with_note(json!(edge))).unwrap();
    }

    #[test]
    fn consent_card_picks_refuse_any_note() {
        assert_eq!(
            refusal(CardPicks::from_check(&with_note(json!(NOTE)))),
            (
                "consumer_contract_violation".to_owned(),
                Some(json!({"field":"note"}))
            )
        );
        CardPicks::from_check(&picks()).unwrap();
    }

    fn preselecting(preselected: Value) -> Value {
        json!({"sections":[{"key":"alfonsos","kind":"alfonso",
            "label":"Which Fonsos may use Linear?","min":0,"max":2,
            "options":[{"id":"agent_2","label":"Ada"},{"id":"agent_1","label":"Grace"},
                {"id":"agent_3","label":"Sam"}],
            "preselected":preselected}]})
    }

    fn preselected_refusal() -> (String, Option<Value>) {
        (
            "consumer_contract_violation".to_owned(),
            Some(json!({"field":"preselected"})),
        )
    }

    #[test]
    fn review_preselected_is_kept_unchanged_and_covered_by_the_picks_digest() {
        let mut digests = BTreeSet::new();
        // Ids follow the order of `options`, not id order, and may skip options.
        for ids in [
            json!(["agent_2"]),
            json!(["agent_3"]),
            json!(["agent_2", "agent_1"]),
            json!(["agent_2", "agent_3"]),
        ] {
            let value = preselecting(ids);
            let read = CardPicks::from_review_check(&value).unwrap();
            assert_eq!(read.card_picks, value);
            assert!(digests.insert(read.picks_digest.clone()), "{value}");
            // The submitted selections are checked against the options alone:
            // they need not match the preselection, and are never filled from it.
            for selections in [json!({"alfonsos":[]}), json!({"alfonsos":["agent_1"]})] {
                assert_eq!(
                    read.verify_selections(Some(&selections)).unwrap(),
                    &selections
                );
            }
            assert!(read.verify_selections(None).is_err());
        }
        let mut without = preselecting(json!([]));
        without["sections"][0]
            .as_object_mut()
            .unwrap()
            .remove("preselected");
        let without = CardPicks::from_review_check(&without).unwrap();
        assert!(digests.insert(without.picks_digest));
    }

    #[test]
    fn review_preselected_is_refused_unless_it_lists_offered_ids_in_option_order() {
        for (case, ids) in [
            ("empty", json!([])),
            ("null", Value::Null),
            ("string", json!("agent_2")),
            ("object", json!({"agent_2":true})),
            ("number element", json!([2])),
            ("null element", json!(["agent_2", null])),
            ("unknown id", json!(["agent_4"])),
            ("unknown second id", json!(["agent_2", "agent_4"])),
            ("duplicate", json!(["agent_2", "agent_2"])),
            ("out of order", json!(["agent_1", "agent_2"])),
            // Offered, distinct and in order, but one more than `max`.
            ("over max", json!(["agent_2", "agent_1", "agent_3"])),
        ] {
            assert_eq!(
                refusal(CardPicks::from_review_check(&preselecting(ids))),
                preselected_refusal(),
                "{case}"
            );
        }
    }

    #[test]
    fn review_preselected_is_checked_against_its_own_section() {
        let mut value = preselecting(json!(["agent_2"]));
        let mut second = picks()["sections"][0].clone();
        second["key"] = json!("others");
        second["preselected"] = json!(["agent_0000000000000001"]);
        value["sections"].as_array_mut().unwrap().push(second);
        CardPicks::from_review_check(&value).unwrap();
        // `agent_2` is offered only in the first section.
        value["sections"][1]["preselected"] = json!(["agent_2"]);
        assert_eq!(
            refusal(CardPicks::from_review_check(&value)),
            preselected_refusal()
        );
    }

    #[test]
    fn consent_card_picks_refuse_any_preselected() {
        for ids in [json!(["agent_2"]), json!([]), Value::Null] {
            assert_eq!(
                refusal(CardPicks::from_check(&preselecting(ids))),
                preselected_refusal()
            );
        }
    }

    fn about(members: Value) -> Value {
        let mut value = picks();
        value["sections"][0]
            .as_object_mut()
            .unwrap()
            .extend(members.as_object().unwrap().clone());
        value
    }

    fn pins(names: &[&str]) -> Value {
        names
            .iter()
            .map(|name| json!({"package":name,"version":"1.0.0"}))
            .collect()
    }

    #[test]
    fn review_card_picks_package_names_are_left_out_of_the_picks_digest() {
        let bare = CardPicks::from_review_check(&picks()).unwrap();
        let sixteen: Vec<_> = (10..26).map(|n| format!("@example/plugin-{n}")).collect();
        let sixteen: Vec<_> = sixteen.iter().map(String::as_str).collect();
        for members in [
            json!({"package":"@example/plugin-a","version":"1.0.0"}),
            json!({"packages":pins(&["@example/plugin-a", "@example/plugin-b"])}),
            json!({"packages":pins(&sixteen)}),
        ] {
            let read = CardPicks::from_review_check(&about(members)).unwrap();
            assert_eq!(read, bare);
        }
        // Everything else in a section that names several packages is covered.
        let mut shared = about(json!({
            "packages":pins(&["@example/plugin-a", "@example/plugin-b"])
        }));
        for (member, value) in [
            ("note", json!(NOTE)),
            ("preselected", json!(["agent_0000000000000001"])),
        ] {
            let before = CardPicks::from_review_check(&shared).unwrap().picks_digest;
            shared["sections"][0][member] = value.clone();
            let read = CardPicks::from_review_check(&shared).unwrap();
            assert_eq!(read.card_picks["sections"][0][member], value);
            assert_ne!(read.picks_digest, before, "{member}");
        }
    }

    #[test]
    fn review_card_picks_refuse_a_malformed_packages_list() {
        let seventeen: Vec<_> = (10..27).map(|n| format!("@example/plugin-{n}")).collect();
        let seventeen: Vec<_> = seventeen.iter().map(String::as_str).collect();
        let two = pins(&["@example/plugin-a", "@example/plugin-b"]);
        for (case, members) in [
            (
                "both forms",
                json!({"package":"@example/plugin-a","version":"1.0.0","packages":two}),
            ),
            (
                "with package",
                json!({"package":"@example/plugin-a","packages":two}),
            ),
            ("with version", json!({"version":"1.0.0","packages":two})),
            ("null", json!({"packages":null})),
            ("object", json!({"packages":{}})),
            ("empty", json!({"packages":[]})),
            ("one", json!({"packages":pins(&["@example/plugin-a"])})),
            ("seventeen", json!({"packages":pins(&seventeen)})),
            (
                "unsorted",
                json!({"packages":pins(&["@example/plugin-b", "@example/plugin-a"])}),
            ),
            (
                "duplicate",
                json!({"packages":pins(&["@example/plugin-a", "@example/plugin-a"])}),
            ),
            (
                "two versions of one package",
                json!({"packages":[{"package":"@example/plugin-a","version":"1.0.0"},
                    {"package":"@example/plugin-a","version":"2.0.0"}]}),
            ),
            (
                "no version",
                json!({"packages":[{"package":"@example/plugin-a"},two[1]]}),
            ),
            (
                "extra member",
                json!({"packages":[
                    {"package":"@example/plugin-a","version":"1.0.0","kind":"plugin"},two[1]]}),
            ),
        ] {
            assert_eq!(
                refusal(CardPicks::from_review_check(&about(members))),
                (
                    "consumer_contract_violation".to_owned(),
                    Some(json!({"field":"packages"}))
                ),
                "{case}"
            );
        }
        for half in [
            json!({"package":"@example/plugin-a"}),
            json!({"version":"1.0.0"}),
        ] {
            assert_eq!(
                refusal(CardPicks::from_review_check(&about(half))).0,
                "consumer_contract_violation"
            );
        }
    }

    #[test]
    fn consent_card_picks_refuse_package_names() {
        for members in [
            json!({"package":"@example/plugin-a","version":"1.0.0"}),
            json!({"packages":pins(&["@example/plugin-a", "@example/plugin-b"])}),
        ] {
            assert_eq!(
                refusal(CardPicks::from_check(&about(members))).0,
                "consumer_contract_violation"
            );
        }
    }
}
