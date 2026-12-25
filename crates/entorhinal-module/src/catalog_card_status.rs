use entorhinal_core::{
    agent::consent::{GrantContainer, RecordedSettlement},
    catalog_agent::CardPicks,
};
use serde::Deserialize;
use serde_json::{json, Value};
use subc_protocol::Principal;

use crate::{encode_result, HandlerError, ProjectsHandler};

pub(super) const METHOD: &str = "catalog.card_status";

/// The most bytes of signed permissions in one reply.
const MAX_GRANT_CONTAINERS: usize = 1_048_576;

/// The signed permissions for the sections of `picks`. A container that names
/// another section, or none, belongs to no module that asks here, so it is
/// left out.
fn section_containers<'a>(
    picks: &CardPicks,
    answer: &'a RecordedSettlement,
) -> Vec<&'a GrantContainer> {
    let sections = picks.card_picks["sections"].as_array();
    answer
        .grant_containers
        .iter()
        .filter(|container| {
            container.section.as_deref().is_some_and(|name| {
                sections.is_some_and(|sections| sections.iter().any(|s| s["key"] == name))
            })
        })
        .collect()
}

pub(super) fn admit(principal: Option<&Principal>) -> Result<&str, HandlerError> {
    if let Some(Principal::Reserved { module_id }) = principal {
        return Ok(module_id);
    }
    Err(HandlerError::new(
        "caller_forbidden",
        "catalog.card_status requires a reserved module",
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    card_id: String,
}

impl ProjectsHandler {
    pub(super) fn catalog_card_status(
        &self,
        params: Value,
        principal: Option<&Principal>,
    ) -> Result<Vec<u8>, HandlerError> {
        let module_id = admit(principal)?;
        let Request { card_id } = serde_json::from_value(params).map_err(crate::invalid_params)?;
        let Some(card) = self.with_store(|store| store.catalog_install_card(&card_id))? else {
            return encode_result(json!({"state":"unknown"}));
        };
        if !matches!(module_id, "basal" | "prefrontal")
            && !card.facts.contains_key(module_id)
            && !card
                .picks
                .as_ref()
                .is_some_and(|(module, _)| module == module_id)
        {
            return encode_result(json!({"state":"unknown"}));
        }
        let picks_digest = card.picks.as_ref().and_then(|(module, picks)| {
            (module_id == module && module_id != "basal").then_some(&picks.picks_digest)
        });
        let mut selections = None;
        let mut grant_containers = Vec::new();
        let (state, answered_at) = match &card.settlement {
            None if card
                .expires_at_ms
                .is_some_and(|expiry| (self.clock)() >= expiry) =>
            {
                ("expired", None)
            }
            None => ("pending", None),
            Some(answer) => match (answer.state.as_ref(), answer.choice.as_deref()) {
                ("answered", Some("approve_once" | "approve_always_publisher")) => {
                    match &card.picks {
                        None => ("approved", Some(answer.settled_at_ms)),
                        Some((module, picks)) => match card.verify_picks(picks, answer) {
                            Ok(selected) => {
                                if picks_digest.is_some() {
                                    selections = Some(json!({(module):selected}));
                                }
                                if module_id == module {
                                    grant_containers = section_containers(picks, answer);
                                }
                                ("approved", Some(answer.settled_at_ms))
                            }
                            // A settlement that cannot approve an install cannot
                            // prove approval to its consumers either.
                            Err(_) => ("expired", None),
                        },
                    }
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
        if let Some(digest) = picks_digest {
            reply["picks_digest"] = json!(digest);
        }
        if let Some(selections) = selections {
            reply["selections"] = selections;
        }
        if !grant_containers.is_empty() {
            if serde_json::to_vec(&grant_containers)
                .map_or(true, |bytes| bytes.len() > MAX_GRANT_CONTAINERS)
            {
                return Err(HandlerError::new(
                    "reply_too_large",
                    "the signed permissions of this card exceed 1 MiB",
                ));
            }
            reply["grant_containers"] = json!(grant_containers);
            let unpublished =
                self.with_store(|store| store.catalog_approval_unpublished_grants(&card_id))?;
            if !unpublished.is_empty() {
                // The computers named in the permissions may not have them yet.
                reply["grant_publish_pending"] = json!(true);
            }
        }
        encode_result(reply)
    }
}
