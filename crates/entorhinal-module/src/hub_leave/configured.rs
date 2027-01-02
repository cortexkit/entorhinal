use entorhinal_core::hub_leave::{Reservation, SelectedHub};
use serde::{Deserialize, Deserializer};

use super::not_ready;
use crate::{hub_move::HubRef, HandlerError, ProjectsHandler};

pub(super) fn present_fleet<'de, D: Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    String::deserialize(d).map(Some)
}

pub(super) fn changed() -> HandlerError {
    HandlerError::new(
        "join_report_changed",
        "the join report changed; review it again",
    )
}

pub(super) fn check_origin(
    reservation: &Reservation,
    configured: &HubRef,
) -> Result<(), HandlerError> {
    if configured.id == reservation.binding.installed_hub_id {
        return Ok(());
    }
    if configured.id == reservation.binding.hub_id
        && reservation
            .target_generation
            .is_none_or(|generation| generation == configured.generation)
    {
        return Err(not_ready());
    }
    Err(changed())
}

impl ProjectsHandler {
    pub(crate) async fn leave_configured_hub(&self) -> Result<HubRef, HandlerError> {
        #[cfg(test)]
        if let Some(status) = self
            .health
            .hub
            .movement
            .leave_hub_status
            .lock()
            .unwrap()
            .clone()
        {
            return crate::hub_transport::configured::decode_status(status);
        }
        self.hub_switch
            .as_ref()
            .ok_or_else(not_ready)?
            .configured_hub()
            .await
    }

    pub(crate) fn leave_selection(&self, configured: &HubRef) -> SelectedHub {
        SelectedHub {
            id: configured.id.clone(),
            generation: configured.generation,
            observed: self.health.hub.movement.observed_join(configured),
        }
    }
}
