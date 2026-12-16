use crate::{hub_moves::Node, HandlerError};
use entorhinal_core::{
    catalog_install_target::InstallSelection, move_record::MoveParticipant,
    session_carry::PACKAGE_CLOSURE_KIND, RegistryError, RegistryStore,
};
use serde::Serialize;
use serde_json::{json, Value};

#[derive(Debug, Default, PartialEq, Eq, Serialize)]
struct Digests {
    pin_digest: Option<String>,
    incarnation_digest: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct InstallReadiness {
    digests: Option<Digests>,
    waiting: Vec<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct NodeOverflow {
    pub full_bytes: usize,
    pub published_bytes: usize,
    pub participants_dropped: usize,
    pub waiting_total: usize,
    pub waiting_published: usize,
    pub readiness_reduced: bool,
}

impl InstallReadiness {
    pub(crate) fn read(store: &RegistryStore) -> Result<Self, HandlerError> {
        let snapshot = store.catalog_install_generation_snapshot()?;
        let selected_digest = snapshot.selection.digest().map_err(RegistryError::from)?;
        let selected_incarnation = snapshot.selection.incarnation_digest();
        let current = snapshot
            .generations
            .iter()
            .filter(|(generation, facts)| {
                generation.pin_digest == selected_digest
                    && facts.incarnation_digest.as_deref() == Some(&selected_incarnation)
            })
            .max_by_key(|(generation, _)| generation.state == "ready");
        let digests = snapshot
            .generations
            .iter()
            .find(|(generation, _)| matches!(generation.state.as_str(), "active" | "degraded"))
            .map_or_else(Digests::default, |(generation, facts)| Digests {
                pin_digest: Some(generation.pin_digest.clone()),
                incarnation_digest: facts.incarnation_digest.clone(),
            });
        let mut waiting = Vec::new();
        for pin in &snapshot.selection.closure {
            if current.is_some_and(|(_, facts)| facts.skipped.contains_key(&pin.name)) {
                continue;
            }
            if store.catalog_selected_pin_needs_local_approval(pin)? {
                waiting.push(format!("{}@{}", pin.name, pin.version));
            }
        }
        waiting.sort_unstable();
        Ok(Self {
            digests: Some(digests),
            waiting,
        })
    }

    pub(crate) fn from_node(node: &Node, body: &Value) -> Option<Self> {
        // The node reader treats omitted and null digests alike. Admission
        // must distinguish an older record from one reporting no generation.
        Some(Self {
            digests: (body.get("install_pin_digest").is_some()
                && body.get("install_incarnation_digest").is_some())
            .then(|| Digests {
                pin_digest: node.install_pin_digest.clone(),
                incarnation_digest: node.install_incarnation_digest.clone(),
            }),
            waiting: node.install_trust_waiting.clone()?,
        })
    }

    pub(crate) fn write_to_node(
        mut self,
        key: &str,
        writer: &str,
        body: &mut Value,
        keep_declarations: bool,
    ) -> Result<Option<NodeOverflow>, HandlerError> {
        let digests = self.digests.take().unwrap_or_default();
        body["install_pin_digest"] = json!(digests.pin_digest);
        body["install_incarnation_digest"] = json!(digests.incarnation_digest);
        body["install_trust_waiting"] = json!(self.waiting);
        let size = |body: &Value| crate::fleet_record::sealed_node_size(key, writer, body);
        let limit = crate::hub_transport::kv_value_limit(key);
        let full_bytes = size(body)?;
        let fits = |body: &Value| -> Result<bool, HandlerError> { Ok(size(body)? <= limit) };
        let participants = |body: &Value| body["participants"].as_array().map_or(0, Vec::len);
        let initial_participants = participants(body);
        let full = self.waiting.len();
        let overflow = |body: &Value, waiting_published, readiness_reduced| {
            Ok(Some(NodeOverflow {
                full_bytes,
                published_bytes: size(body)?,
                participants_dropped: initial_participants - participants(body),
                waiting_total: full,
                waiting_published,
                readiness_reduced,
            }))
        };
        if full_bytes <= limit {
            return Ok(None);
        }
        if self.waiting.is_empty() && !keep_declarations {
            // Participant metadata must not prevent a newer readiness record
            // from replacing an old one.
            body["participants"] = json!([]);
            return overflow(body, 0, false);
        }
        body["install_pin_digest"] = Value::Null;
        body["install_incarnation_digest"] = Value::Null;
        body["install_trust_waiting"] = json!(&self.waiting[..full.min(1)]);
        if !fits(body)? && !keep_declarations {
            body["participants"] = json!([]);
        }
        if full == 0 || !fits(body)? {
            // Missing readiness fields refuse a move, whereas an empty list
            // with null digests may not. Preserve the previous declarations
            // when discovery is unavailable, even if they fill the record.
            body.as_object_mut()
                .unwrap()
                .remove("install_trust_waiting");
            if !fits(body)? {
                let fields = body.as_object_mut().unwrap();
                fields.remove("install_pin_digest");
                fields.remove("install_incarnation_digest");
            }
            return overflow(body, 0, true);
        }
        let (mut low, mut high) = (1, full);
        while low < high {
            let mid = low + (high - low).div_ceil(2);
            body["install_trust_waiting"] = json!(&self.waiting[..mid]);
            if fits(body)? {
                low = mid;
            } else {
                high = mid - 1;
            }
        }
        body["install_trust_waiting"] = json!(&self.waiting[..low]);
        crate::hub_transport::check_kv_size(
            key,
            crate::fleet_record::sealed_node_size(key, writer, body)?,
        )?;
        overflow(body, low, true)
    }
}

pub(crate) fn check(
    selection: &InstallSelection,
    published: Option<InstallReadiness>,
) -> Result<(), RegistryError> {
    let expected = Digests {
        pin_digest: Some(selection.digest().map_err(RegistryError::from)?),
        incarnation_digest: Some(selection.incarnation_digest()),
    };
    if published.as_ref().is_some_and(|node| {
        node.waiting.is_empty()
            && node.digests.as_ref().is_some_and(|digests| {
                *digests == expected
                    || (selection.closure.is_empty() && *digests == Digests::default())
            })
    }) {
        return Ok(());
    }
    let InstallReadiness { digests, waiting } = published.unwrap_or(InstallReadiness {
        digests: None,
        waiting: Vec::new(),
    });
    Err(RegistryError::Domain {
        code: "install_set_not_ready".into(),
        message: "the destination has not activated the applied install set".into(),
        detail: Some(
            json!({"packages":waiting,"expected":expected,"published":digests.unwrap_or_default()}),
        ),
    })
}

/// Keep a participant's live refs without rewriting the signed or sealed plan.
/// Only participants that had nothing but package data disappear.
pub(crate) fn keep_live_refs(participant: &mut MoveParticipant) -> bool {
    let originally_empty = participant.refs.is_empty();
    participant
        .refs
        .retain(|r| r.ref_kind != PACKAGE_CLOSURE_KIND);
    originally_empty || !participant.refs.is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

    #[tokio::test(start_paused = true)]
    async fn install_readiness_requires_both_fields_and_no_waiting_even_with_matching_digests() {
        let empty = InstallSelection::default();
        let mut node = json!({"v":1,"box":"02".repeat(16),"participants":[],"written_at":700,
            "install_pin_digest":empty.digest().unwrap(),"install_incarnation_digest":empty.incarnation_digest(),
            "install_trust_waiting":["@example/waiting@1.0.0"]});
        let read =
            |body: &Value| InstallReadiness::from_node(&Node::deserialize(body).unwrap(), body);
        assert!(
            matches!(check(&empty, read(&node)), Err(RegistryError::Domain { code, .. }) if code == "install_set_not_ready")
        );
        node["install_trust_waiting"] = json!([]);
        check(&empty, read(&node)).unwrap();
        node["install_pin_digest"] = json!("0".repeat(64));
        assert!(check(&empty, read(&node)).is_err());
        node["install_incarnation_digest"] = Value::Null;
        node.as_object_mut().unwrap().remove("install_pin_digest");
        assert!(
            matches!(check(&empty, read(&node)), Err(RegistryError::Domain { detail: Some(detail), .. }) if detail["published"] == json!({"pin_digest":null,"incarnation_digest":null}))
        );
    }
}
