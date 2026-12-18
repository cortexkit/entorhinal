use std::time::Duration;

use entorhinal_core::catalog_auto_updates::SetRequest;
use serde_json::Value;
use tokio::time::Instant;

use crate::{invalid_params, principal_label, HandlerError, ProjectsHandler, RouteKey};

pub(super) use entorhinal_core::catalog_auto_updates::SET_OP as SET;

impl ProjectsHandler {
    pub(super) async fn catalog_auto_updates_set(
        &self,
        params: Value,
        route: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let admission = self.admission_for(route);
        let peer = crate::catalog_install_target::review_v2::admit(&admission)?;
        self.admit_store_method(SET)?;
        let req: SetRequest = serde_json::from_value(params).map_err(invalid_params)?;
        req.validate()?;
        let deadline = received + Duration::from_secs(25);
        let (key, digest) = Self::auto_updates_hub_request(&req)?;
        let hub_ready = self.residence().is_some_and(|residence| residence.ready());
        let check = req.clone();
        let (cached, expected_hub) = self
            .served_hub_sql()
            .run(deadline, SET, move |store| {
                let hub = store.hub_log_base()?.is_some();
                let setting = store
                    .catalog_current_auto_updates(hub_ready)?
                    .ok_or_else(|| {
                        HandlerError::new("hub_not_ready", "the shared registry is not ready")
                    })?;
                let reply = if hub {
                    store.hub_local_reply(&key, &digest)?
                } else {
                    None
                };
                let reply = match reply {
                    Some(reply) => Some(reply),
                    None => store.probe_catalog_auto_updates(&check)?,
                };
                check.check_fleet(&setting)?;
                if let Some(reply) = reply {
                    return Ok((Some(reply), hub));
                }
                check.check(setting)?;
                Ok((None, hub))
            })
            .await?;
        if let Some(reply) = cached {
            return crate::shared_write::hub_reply(reply);
        }
        let computer = match self
            .health
            .origin
            .daemon_id()
            .filter(|id| crate::hub_membership::box_id(id))
        {
            Some(id) => Some(id.to_owned()),
            None => self.catalog_use_local_box(deadline).await,
        }
        .filter(|id| crate::hub_membership::box_id(id))
        .ok_or_else(|| {
            HandlerError::new("hub_not_ready", "the local computer id is unavailable")
        })?;
        let summary = if req.on {
            "Turn on automatic package updates on all computers"
        } else {
            "Turn off automatic package updates on all computers"
        };
        let mut confirmation = self.confirm_catalog_operator(route, summary, peer).await?;
        let principal = principal_label(admission.principal.as_ref());
        let deadline = Instant::now() + Duration::from_secs(25);
        tokio::select! {
            biased;
            _ = confirmation.cancelled.wait_for(|closed| *closed) => Err(crate::agent_ops::OperatorConfirmError::Declined.into()),
            reply = self.write_catalog_auto_updates(req, computer, &principal, expected_hub, deadline) => reply,
        }
    }
}
