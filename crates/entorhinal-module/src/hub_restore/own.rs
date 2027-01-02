use entorhinal_core::hub_own_start::{
    OwnStart, PREPARING_KEYS, RENEWING, WAITING, WRITING_SNAPSHOT,
};

use super::{
    changed, prepare_vault, renewing, request_renewal, require, require_vault, HandlerError, List,
    Reason, Renewed, Runtime, Switch, BUS_UPDATE, VAULT_UPDATE,
};
use tokio::time::Instant;

pub(super) async fn start(
    switch: &Switch,
    runtime: &Runtime,
    start: OwnStart,
    deadline: Instant,
) -> Result<(), HandlerError> {
    let client = switch.renew_client()?;
    require_vault(client, deadline).await?;
    require(client, "ckbus", "bus-hub-renew/v1", BUS_UPDATE, deadline).await?;
    runtime
        .sql
        .run(deadline, "check_hub_own_start", |store| {
            if let Some(fence) = store.fence() {
                return Err(fence.refusal().into());
            }
            store.check_enable_preconditions(0)?;
            Ok(())
        })
        .await?;
    let step = start.step;
    let key = start.request_key;
    if matches!(step, WAITING | RENEWING) {
        let expected = if let Some(pin) = start.renewing_hub_id {
            pin
        } else {
            let hub = client.configured(deadline).await?;
            advance(runtime, &key, WAITING, RENEWING, Some(&hub.id), deadline).await?;
            hub.id
        };
        // The bus verifies that the selected pin belongs to this computer.
        // Do not infer this from an empty log or a change in the selected pin.
        return match request_renewal(client, &expected, Reason::Unpaired, &key, deadline).await {
            Ok(Renewed::Renewed { hub_id }) if hub_id != expected => {
                advance(
                    runtime,
                    &key,
                    RENEWING,
                    PREPARING_KEYS,
                    Some(&hub_id),
                    deadline,
                )
                .await?;
                Err(renewing())
            }
            Ok(Renewed::Renewed { .. }) => Err(changed()),
            Ok(Renewed::Renewing) => Err(renewing()),
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "hub_in_use" | "hub_elsewhere" | "hub_changed" | "not_ready" | "vault_too_old"
                ) =>
            {
                // A definite refusal did not change the pin. The person can
                // call this off, but a lost answer must keep the hold.
                advance(runtime, &key, RENEWING, WAITING, None, deadline).await?;
                match error.code.as_str() {
                    "hub_in_use" => Err(error),
                    "vault_too_old" => Err(super::update(VAULT_UPDATE)),
                    _ => Err(renewing()),
                }
            }
            Err(error) => Err(error),
        };
    }
    let hub = client.configured(deadline).await?;
    if start.new_hub_id.as_deref() != Some(&hub.id) {
        return Err(renewing());
    }
    switch.restore_session(&hub, deadline).await?;
    if step != WRITING_SNAPSHOT {
        if !matches!(
            switch.restore_list(runtime, &hub, 0, deadline).await?,
            List::Empty
        ) {
            return Err(changed());
        }
        prepare_vault(switch, runtime, &key, &hub, Reason::Unpaired, deadline).await?;
        if !matches!(
            switch.restore_list(runtime, &hub, 0, deadline).await?,
            List::Empty
        ) {
            return Err(changed());
        }
        let own_box = switch.local_box(deadline).await?;
        let now = (runtime.clock)();
        runtime
            .sql
            .run(deadline, "switch_hub_own_start", move |store| {
                store.backup_before_hub_own_start(&key, now)?;
                store.switch_for_hub_own_start(
                    &key,
                    &crate::hub_write::new_op_id()?,
                    &own_box,
                    now,
                )?;
                Ok(())
            })
            .await?;
        runtime.shared.lock().unwrap().take();
    }
    runtime.health.hub.movement.set_installed(None);
    switch.restore_session(&hub, deadline).await?;
    switch.finish(runtime, deadline).await
}

async fn advance(
    runtime: &Runtime,
    key: &str,
    from: i64,
    to: i64,
    renewal_target: Option<&str>,
    deadline: Instant,
) -> Result<(), HandlerError> {
    let key = key.to_owned();
    let renewal_target = renewal_target.map(str::to_owned);
    runtime
        .sql
        .run(deadline, "advance_hub_own_start", move |store| {
            Ok(store.advance_hub_own_start(&key, from, to, renewal_target.as_deref())?)
        })
        .await
}
