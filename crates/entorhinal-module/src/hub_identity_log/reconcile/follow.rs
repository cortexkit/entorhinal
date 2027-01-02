use entorhinal_core::hub_reconcile::{FenceHistory, FenceResolution};

use super::*;

pub(crate) enum FenceState {
    Open,
    Ended,
    Applying,
}

pub(crate) async fn follow_fence<T: LogTransport>(
    transport: &Arc<T>,
    health: &Arc<HealthGauges>,
    sql: &HubSql,
    client: &dyn crate::hub_reconcile::callosum::PermissionRecoveryClient,
    deadline: Instant,
) -> Result<FenceState, HandlerError> {
    let (incident, applying) = sql
        .run(deadline, "inspect_reconcile_fence", |store| {
            Ok((
                store.hub_reconcile_incident()?,
                store.pending_hub_reconcile()?.is_some(),
            ))
        })
        .await?;
    if applying {
        return Ok(FenceState::Applying);
    }
    let Some(incident) = incident else {
        return Ok(FenceState::Ended);
    };
    let movement = &health.hub.movement;
    let connection = movement.connection();
    let Some(hub) = connection.hub.as_ref().filter(|_| !connection.moving) else {
        return Ok(FenceState::Open);
    };
    let same_hub = hub.id == incident.identity.hub_id;
    if same_hub && incident.hold_acknowledged {
        // Only a confirmed apply can finish an acknowledged hold on this hub.
        return Ok(FenceState::Open);
    }
    let compared = sql
        .run(deadline, "reconcile_fence_history", |store| {
            Ok(store.reconcile_fence_history()?)
        })
        .await?;
    if let Some(compared) = compared.filter(|compared| compared.incident == incident.identity) {
        let reader = transport.for_reconcile(&hub.id, Arc::default());
        let head = reader.log_head(deadline).await?;
        let Some(matches) = compare(reader.as_ref(), &compared, same_hub, head, deadline).await?
        else {
            return Ok(FenceState::Open);
        };
        if !same_hub || matches {
            let publishing = timeout_at(deadline, sql.recovery_writer().lock())
                .await
                .map_err(|_| stale())?;
            let checked_health = health.clone();
            let hub_id = hub.id.clone();
            let now = sql.now_ms();
            let resolution = sql
                .apply(deadline, "resolve_reconcile_fence", move |store| {
                    checked_health.hub.movement.with_connection(|current| {
                        if *current != connection {
                            return Ok(FenceResolution::Unchanged);
                        }
                        let replace = (!matches).then_some((hub_id.as_str(), head));
                        Ok(store.resolve_reconcile_fence(&compared, same_hub, replace, now)?)
                    })
                })
                .await?;
            drop(publishing);
            match resolution {
                FenceResolution::Ended => {
                    sql.recovery_pending().notify_one();
                    return Ok(FenceState::Ended);
                }
                FenceResolution::Replaced(next) => {
                    sql.recovery_pending().notify_one();
                    movement.set_fence_cause(Cause::ListsParted.as_str());
                    movement.breach.store(true, Ordering::Release);
                    health.log_state.store(6, Ordering::Release);
                    let _ = crate::hub_reconcile::handoff_hold(sql, client, movement, &next).await;
                    return Ok(FenceState::Open);
                }
                FenceResolution::Unchanged => return Ok(FenceState::Open),
            }
        }
    }
    let _ = crate::hub_reconcile::handoff_hold(sql, client, movement, &incident).await;
    Ok(FenceState::Open)
}

// None means the hub could not identify its history. A different first fleet
// or an empty new hub belongs to the normal join or seeding path, not repair.
async fn compare<T: LogTransport>(
    reader: &T,
    local: &FenceHistory,
    same_hub: bool,
    head: u64,
    deadline: Instant,
) -> Result<Option<bool>, HandlerError> {
    if head == 0 {
        return Ok(Some(!same_hub));
    }
    let Some(first) = reader.log_entry(1, deadline).await? else {
        return Ok(Some(false));
    };
    if !same_hub
        && install_hub::fleet_id(&first).is_some_and(|fleet| fleet != local.incident.fleet_id)
    {
        return Ok(Some(true));
    }
    if head < (local.installed.applied - local.installed.base) as u64 {
        return Ok(Some(false));
    }
    let Some(entries) = &local.entries else {
        return Ok(None);
    };
    if entries.first() != Some(&first) {
        return Ok(Some(false));
    }
    for (index, bytes) in entries.iter().enumerate().skip(1) {
        if reader.log_entry(index as u64 + 1, deadline).await?.as_ref() != Some(bytes) {
            return Ok(Some(false));
        }
    }
    Ok(Some(true))
}
