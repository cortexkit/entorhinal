use super::{DoorError, Failure, Plan, Source};
use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Owner {
    pub(super) agent_id: String,
    pub(super) claim_epoch: u64,
}

impl Source {
    pub(super) async fn choose_seal_owner(&self, plan: &mut Plan) -> Result<(), Failure> {
        // A catalog failure is not a declaration that Engram lacks support.
        // Retry before setting seal_sent, which freezes the request for replay.
        if super::keep_copy::supports_cut_owner(self.worker.discovery.as_ref())
            .await
            .map_err(|_| Failure::door("catalog.list", DoorError::OutcomeUnknown))?
        {
            plan.source.seal_owner = Some(Owner {
                agent_id: plan.agent_id.clone(),
                claim_epoch: plan.claim_version,
            });
        }
        Ok(())
    }
}
