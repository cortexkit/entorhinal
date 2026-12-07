use serde::Deserialize;
use serde_json::{json, Value};
use subc_protocol::Principal;

use crate::{encode_result, HandlerError, ProjectsHandler};

pub(super) const METHOD: &str = "catalog.card_status";

pub(super) fn admit(principal: Option<&Principal>) -> Result<(), HandlerError> {
    if matches!(principal, Some(Principal::Reserved { module_id }) if module_id == "basal") {
        return Ok(());
    }
    Err(HandlerError::new(
        "caller_forbidden",
        "catalog.card_status requires reserved:basal",
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    card_id: String,
}

impl ProjectsHandler {
    pub(super) fn catalog_card_status(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        let Request { card_id } = serde_json::from_value(params).map_err(crate::invalid_params)?;
        let Some(card) = self.with_store(|store| store.catalog_install_card(&card_id))? else {
            return encode_result(json!({"state":"unknown"}));
        };
        let (state, answered_at) = match &card.settlement {
            None => ("pending", None),
            Some(answer) => match (answer.state.as_str(), answer.choice.as_deref()) {
                ("answered", Some("approve_once" | "approve_always_publisher")) => {
                    ("approved", Some(answer.settled_at_ms))
                }
                ("answered", Some("deny")) => ("declined", Some(answer.settled_at_ms)),
                // Expiry, withdrawal or an unrecognized answer proves no approval.
                _ => ("expired", None),
            },
        };
        let mut reply = json!({
            "state": state,
            "subject": {"name": card.name, "version": card.version},
            "facts": card.facts,
        });
        if let Some(time) = answered_at {
            reply["answered_at_ms"] = json!(time);
        }
        encode_result(reply)
    }
}
