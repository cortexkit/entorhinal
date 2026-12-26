use std::collections::{BTreeMap, BTreeSet};

use cingulate_grant::PickedGrant;
use entorhinal_catalog::{jcs, sha256_hex};
use serde::{de::IgnoredAny, Deserialize, Deserializer, Serialize};
use serde_json::{json, Value};

use crate::{agent::consent::RecordedSettlement, RegistryError};

/// The most packages one review pick section can name.
const MAX_SECTION_PACKAGES: usize = 16;

/// A device can sign at most 64 permission records with one list signature.
const MAX_GRANT_RECORDS: usize = 64;

/// Keep the original value alongside the digest returned to the card server.
/// The typed view is only for validation; it never replaces the consumer value.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CardPicks {
    pub card_picks: Value,
    pub picks_digest: String,
    /// The `grant` of each section that offers signed permissions, by section
    /// key, exactly as the consumer sent it. `card_picks` leaves it out, so
    /// neither `card_picks` nor `picks_digest` changes with the fresh ids and
    /// times that every check puts into its grants.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub section_grants: BTreeMap<String, Value>,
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

/// Removes the grant fields that a consumer mints anew for every check: the
/// issue and delivery times and the grant ids. Two checks of the same offer
/// give equal values afterwards, while any change to what the person would
/// allow, for whom, or on which computers still shows.
pub fn strip_minted_grant_fields(grant: &mut Value) {
    let Some(fields) = grant.as_object_mut() else {
        return;
    };
    fields.remove("issued_at_ms");
    fields.remove("deliver_until_ms");
    for record in fields
        .get_mut("records")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
        .filter_map(Value::as_object_mut)
    {
        record.remove("grant_id");
    }
}

fn grant_violation(problem: &str) -> RegistryError {
    RegistryError::Domain {
        code: "consumer_contract_violation".into(),
        message: format!("consumer returned an invalid card_picks grant: {problem}"),
        detail: Some(json!({"field":"grant"})),
    }
}

/// Takes the `grant` out of every section, in section order.
fn take_grants(picks: &mut Value) -> Vec<Option<Value>> {
    picks
        .get_mut("sections")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
        .map(|section| section.as_object_mut()?.remove("grant"))
        .collect()
}

/// Checks the grants of sections that already passed the pick checks, and
/// returns them by section key.
fn check_grants(
    sections: &Value,
    grants: Vec<Option<Value>>,
    issuer: &str,
) -> Result<BTreeMap<String, Value>, RegistryError> {
    let sections = sections.as_array().into_iter().flatten();
    let mut records = 0;
    let mut grant_ids = BTreeSet::new();
    let mut checked = BTreeMap::new();
    for (section, grant) in sections.zip(grants) {
        let Some(grant) = grant else { continue };
        let offer = PickedGrant::decode(&grant)
            .map_err(|refusal| grant_violation(&format!("{} {}", refusal.code, refusal.field)))?;
        if grant["issuer"] != issuer
            || section
                .get("provider_module")
                .is_some_and(|provider| provider != issuer)
        {
            return Err(grant_violation("the issuer is not the consumer"));
        }
        let offered: BTreeSet<_> = section["options"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|option| option["id"].as_str())
            .collect();
        for mut options in offer.options() {
            records += 1;
            if !options.all(|option| offered.contains(option)) {
                return Err(grant_violation("a holder is not an option of the section"));
            }
        }
        if records > MAX_GRANT_RECORDS {
            return Err(grant_violation("too many records"));
        }
        for record in grant["records"].as_array().into_iter().flatten() {
            if !grant_ids.insert(record["grant_id"].to_string()) {
                return Err(grant_violation("a grant id is used twice"));
            }
        }
        let key = section["key"].as_str().expect("checked section key");
        checked.insert(key.to_owned(), grant);
    }
    Ok(checked)
}

impl CardPicks {
    /// Reads the picks of a check that goes onto a Cingulate consent card.
    /// Cingulate's card decoder accepts no section member beyond the ones in
    /// `Section`, so a section `note` or `preselected` is refused here. So is
    /// a section `grant`, which the check must ask for: see
    /// [`Self::from_check_with_grants`].
    pub fn from_check(value: &Value) -> Result<Self, RegistryError> {
        Self::read(value.clone(), false, None)
    }

    /// Like [`Self::from_check`], for a check that asked the consumer for
    /// `grant` on its sections. `issuer` is the consumer's module id, the only
    /// issuer whose permissions it may offer.
    pub fn from_check_with_grants(value: &Value, issuer: &str) -> Result<Self, RegistryError> {
        Self::read(value.clone(), false, Some(issuer))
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
        Self::read_review(value, None)
    }

    /// Like [`Self::from_review_check`], for a check that asked the consumer
    /// `issuer` for `grant` on its sections.
    pub fn from_review_check_with_grants(
        value: &Value,
        issuer: &str,
    ) -> Result<Self, RegistryError> {
        Self::read_review(value, Some(issuer))
    }

    fn read_review(value: &Value, grant_issuer: Option<&str>) -> Result<Self, RegistryError> {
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
        Self::read(picks, true, grant_issuer)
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

    /// Sections may carry a `grant` only when `grant_issuer` is set.
    fn read(
        mut value: Value,
        review: bool,
        grant_issuer: Option<&str>,
    ) -> Result<Self, RegistryError> {
        let grants = take_grants(&mut value);
        if grant_issuer.is_none() && grants.iter().any(Option::is_some) {
            return Err(grant_violation("the check did not ask for one"));
        }
        let invalid = || violation("card_picks");
        let serialized = serde_json::to_vec(&value).map_err(|_| invalid())?;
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
        if !object_shape(&value) {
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
        let section_grants = match grant_issuer {
            Some(issuer) => check_grants(&value["sections"], grants, issuer)?,
            None => BTreeMap::new(),
        };
        let canonical = jcs::to_string(&value).map_err(|_| invalid())?;
        Ok(Self {
            card_picks: value,
            picks_digest: sha256_hex(canonical.as_bytes()),
            section_grants,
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

    const ISSUER: &str = "plexus";

    /// Two sections, each offering one permission record to its only option.
    fn with_grants() -> Value {
        let section = |key: &str, agent: &str, grant_id: &str| {
            json!({"key":key,"kind":"alfonso","label":"Who may use it?",
            "provider_module":ISSUER,"min":0,"max":1,
            "options":[{"id":agent,"label":"Ada"}],
            "grant":{
                "issuer":ISSUER,"fleet_id":"12".repeat(16),
                "computers":["10".repeat(16)],
                "issued_at_ms":1_000,"deliver_until_ms":2_000,"expires_at_ms":null,
                "access":[{"subject":{"kind":"package","id":key},
                    "actions":[{"id":"list","definition_digest":"ab".repeat(32),
                        "label":"List notes","effect":"read"}]}],
                "records":[{"grant_id":grant_id.repeat(16),"holders":{
                    (agent):{"holder":{"kind":"agent","agent_id":agent}}}}],
                "subject_names":{(key):"Notes"},
            }})
        };
        json!({"sections":[section("notes","agent_1","01"),section("mail","agent_2","02")]})
    }

    fn without_grants(mut picks: Value) -> Value {
        for section in picks["sections"].as_array_mut().unwrap() {
            section.as_object_mut().unwrap().remove("grant");
        }
        picks
    }

    fn grant_refusal() -> (String, Option<Value>) {
        (
            "consumer_contract_violation".to_owned(),
            Some(json!({"field":"grant"})),
        )
    }

    #[test]
    fn section_grants_are_kept_unchanged_outside_the_picks_digest() {
        let offered = with_grants();
        let plain = CardPicks::from_check(&without_grants(offered.clone())).unwrap();
        for read in [
            CardPicks::from_check_with_grants(&offered, ISSUER).unwrap(),
            CardPicks::from_review_check_with_grants(&offered, ISSUER).unwrap(),
        ] {
            assert_eq!(read.picks_digest, plain.picks_digest);
            assert_eq!(read.card_picks, plain.card_picks);
            assert_eq!(read.section_grants.len(), 2);
            for section in offered["sections"].as_array().unwrap() {
                let kept = &read.section_grants[section["key"].as_str().unwrap()];
                assert_eq!(kept, &section["grant"]);
                assert_eq!(kept["subject_names"].as_object().unwrap().len(), 1);
            }
            // A saved plan keeps the grants, and the answer is still checked
            // against the options.
            let saved: CardPicks = serde_json::from_value(json!(read)).unwrap();
            assert_eq!(saved, read);
            let selections = json!({"notes":["agent_1"],"mail":[]});
            saved.verify_selections(Some(&selections)).unwrap();
        }
        // Plans saved without grants keep their exact members.
        assert_eq!(json!(plain).as_object().unwrap().len(), 2);
    }

    #[test]
    fn section_grant_is_refused_unless_the_check_asked_for_it() {
        assert_eq!(
            refusal(CardPicks::from_check(&with_grants())),
            grant_refusal()
        );
        assert_eq!(
            refusal(CardPicks::from_review_check(&with_grants())),
            grant_refusal()
        );
    }

    #[test]
    fn section_grants_are_refused_when_they_do_not_match_their_check() {
        let refused = |value: &Value| {
            assert_eq!(
                refusal(CardPicks::from_check_with_grants(value, ISSUER)),
                grant_refusal(),
                "{value}"
            );
        };
        let wrong_consumer = CardPicks::from_check_with_grants(&with_grants(), "automations");
        assert_eq!(refusal(wrong_consumer), grant_refusal());
        for (pointer, value) in [
            ("/sections/0/grant", Value::Null),
            ("/sections/0/grant/issuer", json!("automations")),
            ("/sections/0/provider_module", json!("automations")),
            ("/sections/0/options/0/id", json!("agent_9")),
            // The other section offers this option.
            (
                "/sections/0/grant/records/0/holders",
                json!({"agent_2":{"holder":{"kind":"agent","agent_id":"agent_2"}}}),
            ),
            // The other section already uses this grant id.
            (
                "/sections/0/grant/records/0/grant_id",
                json!("02".repeat(16)),
            ),
        ] {
            let mut broken = with_grants();
            *broken.pointer_mut(pointer).unwrap() = value;
            refused(&broken);
        }
    }

    #[test]
    fn section_grants_allow_up_to_64_records_across_sections() {
        let many = |count: usize| {
            let mut value = with_grants();
            let template = value["sections"][0].clone();
            let sections = (0..count).collect::<Vec<_>>();
            value["sections"] = sections
                .chunks(16)
                .enumerate()
                .map(|(index, chunk)| {
                    let ids: Vec<_> = chunk.iter().map(|n| format!("agent_{n:02}")).collect();
                    let mut section = template.clone();
                    section["key"] = json!(format!("section-{index}"));
                    section["max"] = json!(ids.len());
                    section["options"] = ids
                        .iter()
                        .map(|id| json!({"id":id,"label":"Ada"}))
                        .collect();
                    section["grant"]["records"] = chunk
                        .iter()
                        .zip(&ids)
                        .map(|(n, id)| {
                            json!({"grant_id":format!("{n:032x}"),
                            "holders":{(id):{"holder":{"kind":"agent","agent_id":id}}}})
                        })
                        .collect();
                    section
                })
                .collect();
            value
        };
        CardPicks::from_check_with_grants(&many(64), ISSUER).unwrap();
        let error = CardPicks::from_check_with_grants(&many(65), ISSUER).unwrap_err();
        assert!(
            matches!(error, RegistryError::Domain { ref code, ref message, .. }
            if code == "consumer_contract_violation" && message.ends_with("too many records")),
            "{error:?}"
        );
    }

    #[test]
    fn grants_from_two_checks_of_one_offer_match_without_their_minted_fields() {
        let first = with_grants()["sections"][0]["grant"].clone();
        let stripped = |mut grant: Value| {
            strip_minted_grant_fields(&mut grant);
            grant
        };
        let mut again = first.clone();
        again["issued_at_ms"] = json!(5_000);
        again["deliver_until_ms"] = json!(6_000);
        again["records"][0]["grant_id"] = json!("0a".repeat(16));
        assert_eq!(stripped(again.clone()), stripped(first.clone()));
        for (pointer, value) in [
            ("/computers", json!(["10".repeat(16), "20".repeat(16)])),
            ("/expires_at_ms", json!(9_000)),
            ("/access/0/actions/0/effect", json!("change")),
            (
                "/records/0/holders/agent_1/holder/agent_id",
                json!("agent_2"),
            ),
            ("/subject_names/notes", json!("Mail")),
        ] {
            let mut changed = again.clone();
            *changed.pointer_mut(pointer).unwrap() = value;
            assert_ne!(stripped(changed), stripped(first.clone()), "{pointer}");
        }
    }
}
