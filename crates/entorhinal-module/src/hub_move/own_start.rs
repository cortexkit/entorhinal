use std::sync::Arc;

use entorhinal_core::hub_move::OwnLists;
use tokio::time::timeout_at;

use super::{admission_reply, Admit, HandlerError, Instant, ProjectsHandler};
use crate::hub_join::JoinKeys;

pub(crate) fn plain_refusal(mut error: HandlerError) -> HandlerError {
    let message = match error.code.as_str() {
        "no_join_pending" => "This computer isn't waiting to sync with another computer.",
        "join_report_changed" => "The sync choice changed. Review it again.",
        "join_not_cancellable" => "This computer has started changing its keys. Let it finish.",
        "hub_move_held" => "Another change to your main computer is still open.",
        "hub_not_ready" => "Your main computer isn't ready yet. Try again.",
        "request_key_reused" => "This request was already used. Start again.",
        "recovery_open" => "Finish fixing the sync problem first.",
        _ => return error,
    };
    error.message = message.into();
    error
}

impl ProjectsHandler {
    pub(super) async fn admit_own_start(
        &self,
        request: Arc<Admit>,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let target = request
            .target_machine_id
            .as_ref()
            .and_then(Option::as_deref);
        if target.is_none()
            || target != self.health.origin.daemon_id()
            || request.target_must_be_member
        {
            return Err(HandlerError::new(
                "invalid_request",
                "Choose this computer as your main computer.",
            ));
        }
        crate::hub_leave::check_hex(&request.request_key, 32, "request_key")?;
        if let Some(join_id) = &request.join_id {
            crate::hub_leave::check_hex(join_id, 32, "join_id")?;
        }

        let deadline = Instant::now() + crate::catch_up::READ_DEADLINE;
        let movement = &self.health.hub.movement;
        let _join = timeout_at(deadline, movement.join_worker.lock())
            .await
            .map_err(|_| crate::hub_leave::not_ready())?;
        let precheck = request.clone();
        if let Some(result) = self
            .move_sql(received, move |handler| {
                handler.with_store(|store| {
                    let now = handler.hub_move_clock_ms(store)?;
                    store.hub_move_admission_precheck(precheck.for_store(handler), now)
                })
            })
            .await?
        {
            return admission_reply(self, result).await;
        }

        let selected = if request.join_id.is_some() {
            Some(self.leave_selection(&self.leave_configured_hub().await?))
        } else {
            None
        };
        let observed = movement.join_target().is_some();
        let live = self.open_moves_for_hub_admission(received).await;
        if let Some((selection, join_id)) = selected.as_ref().zip(request.join_id.as_ref()) {
            let fleet = self.with_store(|store| {
                store.own_start_join_fleet(
                    self.health.origin.daemon_id(),
                    selection,
                    join_id,
                    observed,
                )
            })?;
            if let Some(fleet) = fleet {
                let mut fetch = timeout_at(deadline, movement.join_fetch.lock())
                    .await
                    .map_err(|_| crate::hub_leave::not_ready())?;
                fetch.stop().await;
                let keys = movement.join_keys.get();
                // A crash can leave a join at its initial step even after the vault
                // accepted adoption. Only the vault can distinguish that from
                // a join whose keys are merely held.
                timeout_at(deadline, JoinKeys::drop(keys.as_ref(), &fleet))
                    .await
                    .map_err(|_| crate::hub_leave::not_ready())?
                    .map_err(|error| {
                        if error.code == "fleet_is_current" {
                            crate::hub_join::not_cancellable()
                        } else {
                            error
                        }
                    })?;
                movement.clear_join_log(&selection.id, &fleet);
            }
        }
        let result = self
            .move_sql(received, move |handler| {
                handler.with_store(|store| {
                    let now = handler.hub_move_clock_ms(store)?;
                    let mut for_store = request.for_store(handler);
                    for_store.own_lists = Some(OwnLists {
                        join_id: request.join_id.as_deref(),
                        selected: selected.as_ref(),
                        observed: handler.health.hub.movement.join_target().is_some(),
                    });
                    store.admit_hub_move(for_store, now, live)
                })
            })
            .await?;
        admission_reply(self, result).await
    }

    pub(super) fn wake_after_own_move(&self) {
        self.start_catch_up();
        self.catch_up_wake.notify_one();
        self.commits.notify_waiters();
    }
}
