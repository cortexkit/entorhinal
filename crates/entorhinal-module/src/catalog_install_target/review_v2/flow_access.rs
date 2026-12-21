//! Display rows describe changes, including script edits. Only the comparison
//! from the same consumer check tells the app whether access actually grows.
use super::{json, names, ConsumerCheck, Deserialize, HandlerError, Value};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Comparison<'a> {
    wider: bool,
    #[serde(borrow)]
    growth: Vec<Growth<'a>>,
    #[serde(rename = "clears_values")]
    _clears_values: bool,
}

#[derive(Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(deny_unknown_fields)]
struct Growth<'a> {
    kind: &'a str,
    item: &'a str,
}

pub(super) fn attach(
    proof: &ConsumerCheck,
    name: &str,
    revision: Option<u64>,
    flow: &mut Value,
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
        || !comparison.growth.windows(2).all(|pair| pair[0] < pair[1])
        || comparison
            .growth
            .iter()
            .any(|g| g.kind.trim().is_empty() || g.item.trim().is_empty())
    {
        return Err(invalid());
    }
    let update = flow.get_mut("update").ok_or_else(invalid)?;
    update["access"] = access.clone();
    Ok(())
}
