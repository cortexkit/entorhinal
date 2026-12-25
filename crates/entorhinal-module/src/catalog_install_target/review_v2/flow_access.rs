//! Display rows describe changes, including script edits. Only the comparison
//! from the same consumer check tells the app whether access actually grows.
use super::{json, names, ConsumerCheck, Deserialize, HandlerError, Value};
use entorhinal_core::prompt_text::is_invisible;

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
    #[serde(default)]
    text: Option<&'a str>,
}

impl Growth<'_> {
    fn valid(&self) -> bool {
        !self.kind.trim().is_empty()
            && !self.item.trim().is_empty()
            && self.text.is_none_or(|text| {
                matches!(
                    self.kind,
                    "op_added" | "op_mutate" | "op_model_spend" | "delegate_added"
                ) && !text.trim().is_empty()
                    && text.chars().count() <= 200
                    && !text.chars().any(is_invisible)
            })
    }
}

pub(super) fn strip_growth_text(access: &mut Value) {
    if let Some(growth) = access.get_mut("growth").and_then(Value::as_array_mut) {
        for entry in growth.iter_mut().filter_map(Value::as_object_mut) {
            entry.remove("text");
        }
    }
}

pub(super) fn attach(
    proof: &ConsumerCheck,
    name: &str,
    revision: Option<u64>,
    flow: &mut Value,
    include_growth_text: bool,
) -> Result<(), HandlerError> {
    let Some(fact) = proof.card_facts.as_ref().and_then(|facts| facts.get(name)) else {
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
    let mut access = access.clone();
    if !include_growth_text {
        strip_growth_text(&mut access);
    }
    update["access"] = access;
    Ok(())
}
