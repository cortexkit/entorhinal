use std::collections::BTreeSet;

use entorhinal_catalog::{jcs, sha256_hex};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{json, Value};

use crate::{agent::consent::RecordedSettlement, RegistryError};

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

fn label(text: &str) -> bool {
    !text.is_empty() && text.trim() == text && !text.chars().any(char::is_control)
}

fn too_long(value: &Value) -> bool {
    value.as_str().is_some_and(|text| text.len() > 200)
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

impl CardPicks {
    pub fn from_check(value: &Value) -> Result<Self, RegistryError> {
        let invalid = || RegistryError::Domain {
            code: "consumer_contract_violation".into(),
            message: "consumer returned invalid card_picks".into(),
            detail: Some(json!({"field":"card_picks"})),
        };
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
            return Err(RegistryError::Domain {
                code: "card_picks_too_large".into(),
                message: "consumer card_picks exceed the install-card limits".into(),
                detail: Some(json!({"field":"card_picks"})),
            });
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
