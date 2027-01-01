//! Display rows describe changes, including script edits. Only the comparison
//! from the same consumer check tells the app whether access actually grows.
use super::{consumer_v2, json, names, ConsumerCheck, Deserialize, HandlerError, Value};
use consumer_v2::TemplateWording;
use cortexkit_causes::Text;
use entorhinal_core::prompt_text::is_invisible;

#[derive(Clone, Copy, Default)]
pub(super) struct Wording {
    pub growth_text: bool,
    pub template: TemplateWording,
}

impl Wording {
    pub fn from_accepts(accepts: impl Fn(&str) -> bool) -> Self {
        let growth_text = accepts(consumer_v2::FLOW_GROWTH_TEXT);
        let template = if !growth_text || !accepts(consumer_v2::FLOW_TEMPLATE_TEXT) {
            TemplateWording::None
        } else if accepts(consumer_v2::FLOW_TEMPLATE_WORDS) {
            TemplateWording::Words
        } else {
            TemplateWording::Text
        };
        Self {
            growth_text,
            template,
        }
    }

    pub fn filter(self, access: &mut Value) {
        if let Some(growth) = access.get_mut("growth").and_then(Value::as_array_mut) {
            for entry in growth.iter_mut().filter_map(Value::as_object_mut) {
                if entry
                    .get("kind")
                    .is_some_and(|kind| kind == "template_changed")
                {
                    if self.template < TemplateWording::Words {
                        entry.remove("words");
                    }
                    if self.template < TemplateWording::Text {
                        entry.remove("text");
                    }
                } else if !self.growth_text {
                    entry.remove("text");
                }
            }
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Comparison<'a> {
    wider: bool,
    #[serde(borrow)]
    growth: Vec<Growth<'a>>,
    #[serde(rename = "clears_values")]
    _clears_values: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Growth<'a> {
    kind: &'a str,
    item: &'a str,
    #[serde(default, deserialize_with = "present")]
    text: Option<Value>,
    #[serde(default, deserialize_with = "present")]
    words: Option<Value>,
}

fn present<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(deserializer).map(Some)
}

impl Growth<'_> {
    fn valid(&self) -> bool {
        !self.kind.trim().is_empty()
            && !self.item.trim().is_empty()
            && self.text.as_ref().is_none_or(|text| {
                // Older growth kinds have always treated a null text as absent.
                if self.kind == "template_changed" {
                    text.as_str().is_some_and(|text| {
                        let end = text.trim_end();
                        valid_text(text)
                            && !end.ends_with("...")
                            && end.ends_with(['.', '!', '?', '。', '！', '？'])
                    })
                } else {
                    text.is_null()
                        || matches!(
                            self.kind,
                            "op_added" | "op_mutate" | "op_model_spend" | "delegate_added"
                        ) && text.as_str().is_some_and(valid_text)
                }
            })
            && self.words.as_ref().is_none_or(|words| {
                self.kind == "template_changed"
                    && self.text.is_some()
                    && words.as_array().is_some_and(|phrases| {
                        phrases.len() <= 32 && phrases.iter().all(valid_phrase)
                    })
            })
    }
}

fn valid_text(text: &str) -> bool {
    !text.trim().is_empty() && text.chars().count() <= 200 && !text.chars().any(is_invisible)
}

fn valid_phrase(value: &Value) -> bool {
    value.as_object().is_some_and(|fields| {
        fields
            .keys()
            .all(|key| matches!(key.as_str(), "code" | "module" | "values"))
    }) && Text::from_json(value).is_ok_and(|text| {
        text.check().is_ok() && matches!(text, Text::Phrase(phrase) if phrase.module.is_some())
    })
}

pub(super) fn attach(
    proof: &mut ConsumerCheck,
    name: &str,
    revision: Option<u64>,
    flow: &mut Value,
    wording: Wording,
) -> Result<(), HandlerError> {
    let Some(fact) = proof
        .card_facts
        .as_mut()
        .and_then(|facts| facts.get_mut(name))
    else {
        return Ok(());
    };
    // Missing evidence stays absent. In particular, never infer unchanged
    // access from an empty list of display rows or an automatic-update hint.
    let Some(access) = fact.get("update") else {
        return Ok(());
    };
    let invalid = || HandlerError {
        code: "consumer_contract_violation".into(),
        message: format!(
            "{} returned an invalid access comparison for {name}",
            proof.module_id
        ),
        detail: Some(
            json!({"module_id":proof.module_id,"field":"card_facts.update","package":name}),
        ),
    };
    let id = names::map_name(name).map_err(|_| invalid())?.id;
    let revision = revision.ok_or_else(invalid)?;
    let comparison = Comparison::deserialize(access).map_err(|_| invalid())?;
    if fact["basal_id"] != id
        || fact["version"].as_u64() != Some(revision)
        || !fact["code_hash"]
            .as_str()
            .is_some_and(|s| entorhinal_catalog::is_hex(s, 64))
        || comparison.wider == comparison.growth.is_empty()
        || !comparison
            .growth
            .windows(2)
            .all(|pair| (pair[0].kind, pair[0].item) < (pair[1].kind, pair[1].item))
        || !comparison.growth.iter().all(Growth::valid)
    {
        return Err(invalid());
    }
    let update = flow.get_mut("update").ok_or_else(invalid)?;
    let access = fact.get_mut("update").expect("validated access comparison");
    // Keep old growth text in the proof even if the app cannot display it.
    Wording {
        growth_text: true,
        ..wording
    }
    .filter(access);
    let mut shown = access.clone();
    wording.filter(&mut shown);
    update["access"] = shown;
    Ok(())
}
