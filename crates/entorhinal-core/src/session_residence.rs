//! A conservative, machine-local residence decision for restoring sessions.

use crate::computer_replacement::{read_fence, ComputerFence};
use crate::{claim_cache, move_store, session_lifecycle, RegistryError, RegistryStore};
use serde::Serialize;

#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct SessionResidence {
    pub state: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub held_on: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub holder: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub holder_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub epoch: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cut_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub read_at_ms: Option<i64>,
}

impl SessionResidence {
    fn state(state: &'static str) -> Self {
        Self {
            state,
            agent_id: None,
            held_on: None,
            holder: None,
            holder_name: None,
            epoch: None,
            cut_id: None,
            read_at_ms: None,
        }
    }
}

impl RegistryStore {
    /// The binding, move and sharing state share one read transaction.
    pub fn session_residence(
        &self,
        runner: &str,
        session: &str,
    ) -> Result<SessionResidence, RegistryError> {
        self.session_residence_with(runner, session, |conn, _| {
            claim_cache::load_claim_view(conn, self.is_foreign())
        })
    }

    pub fn hub_session_residence(
        &self,
        runner: &str,
        session: &str,
        context: &claim_cache::HubClaimContext<'_>,
    ) -> Result<SessionResidence, RegistryError> {
        self.session_residence_with(runner, session, |conn, agent| {
            claim_cache::hub_claim_view(conn, agent, context)
        })
    }

    fn session_residence_with(
        &self,
        runner: &str,
        session: &str,
        view: impl FnOnce(&rusqlite::Connection, &str) -> rusqlite::Result<claim_cache::ClaimView>,
    ) -> Result<SessionResidence, RegistryError> {
        self.read(|conn| {
            let Some(binding) =
                session_lifecycle::session_binding_for_key_in(conn, "runner", runner, session)?
            else {
                return Ok(SessionResidence::state("not_registered"));
            };
            let fence = if self.is_foreign() {
                None
            } else {
                read_fence(conn)?
            };
            let rest = match fence {
                Some(ComputerFence::Replaced(replacement)) => {
                    return Ok(SessionResidence {
                        agent_id: Some(binding.agent_id),
                        holder_name: replacement.by,
                        epoch: Some(1),
                        ..SessionResidence::state("elsewhere")
                    });
                }
                Some(ComputerFence::Removed(row)) => Some(row),
                None => None,
            };
            if let Some(held_on) = binding.held_on {
                return Ok(SessionResidence {
                    agent_id: Some(binding.agent_id),
                    held_on: Some(held_on),
                    ..SessionResidence::state("elsewhere")
                });
            }
            let mut result = SessionResidence {
                agent_id: Some(binding.agent_id.clone()),
                ..SessionResidence::state("moving")
            };
            if move_store::where_moves(conn, &binding.agent_id)?
                .0
                .is_some()
            {
                return Ok(result);
            }
            let view = if let Some(row) = rest {
                let view = claim_cache::resting_claim_view(conn, &binding.agent_id, &row)?;
                if view.can_rest() {
                    result.state = "resting";
                    result.epoch = Some(view.claim.epoch);
                    return Ok(result);
                }
                view
            } else {
                view(conn, &binding.agent_id)?
            };
            // An archive has no computer holder. Use the existing read-only
            // state without implying that session data is on another machine.
            result.state = if !view.known
                || view.claim.stale
                || view.claim.integrity_failed
                || view.archive_id.is_some()
                || (view.claim.epoch >= 1 && view.own.is_none())
            {
                "unknown"
            } else {
                match view.status() {
                    "held_here" => "here",
                    "held_elsewhere" => "elsewhere",
                    _ => "unclaimed",
                }
            };
            result.holder_name = view.holder_name(conn)?;
            result.epoch = view.known.then_some(view.claim.epoch);
            result.holder = view.claim.holder;
            result.cut_id = view.claim.cut_id;
            result.read_at_ms = view.read_at_ms;
            Ok(result)
        })
    }
}
