//! Watch removal notices and the registration that makes them actionable.

use std::{
    collections::BTreeSet,
    sync::{Arc, Weak},
    time::Duration,
};

use entorhinal_core::computer_removal::{RemovalObservation, RemovedBy};
use serde::Deserialize;
use serde_json::json;
use subc_client_rs::SubscribeOptions;
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::time;
use tokio_util::sync::CancellationToken;

use super::{
    catalog_consumer::{modules_declare, SubcConsumers},
    log_client::SubcConnector,
    replacement_watch::{task_error, with_store},
    HandlerError, ProjectsHandler, MODULE_ID,
};

#[cfg(test)]
mod tests;

const WATCH: &str = "callosum.fleet_keybook_watch";
const CAPABILITY: &str = "fonso-rests/v1";
const MAX_RETRY: Duration = Duration::from_secs(60);

#[derive(Deserialize)]
struct KeyBook {
    // A reply without this field isn't evidence that the computer returned.
    fleet_id: serde_json::Value,
    box_id: Option<String>,
    removed_from_account: Option<Removal>,
}

#[derive(Deserialize)]
struct Removal {
    at_ms: i64,
    by: Option<String>,
}

pub(super) fn decode(bytes: &[u8]) -> Option<RemovalObservation> {
    let book: KeyBook = serde_json::from_slice(bytes).ok()?;
    if let Some(removal) = book.removed_from_account {
        return (removal.at_ms >= 0).then_some(RemovalObservation::Removed {
            at_ms: removal.at_ms,
            by: match removal.by.as_deref() {
                Some("other_device") => RemovedBy::OtherDevice,
                Some("this_computer") => RemovedBy::ThisComputer,
                _ => RemovedBy::Unknown,
            },
            box_id: book.box_id,
        });
    }
    match book.fleet_id {
        serde_json::Value::Null => Some(RemovalObservation::AccountUnknown),
        serde_json::Value::String(id) if !id.is_empty() => Some(RemovalObservation::InAccount),
        _ => None,
    }
}

impl ProjectsHandler {
    pub(super) async fn apply_removal_observation(
        &self,
        observation: RemovalObservation,
        capable: bool,
    ) -> Result<(), HandlerError> {
        let _transition = self.replacement_watch.transition.lock().await;
        let slot = self.store.clone();
        let fence = tokio::task::spawn_blocking(self.replacement_watch.sql.tracked(move || {
            with_store(&slot, |store| {
                store.record_removal(observation, capable)?;
                Ok(store.fence())
            })
        }))
        .await
        .map_err(task_error)??;
        let stopping = fence.is_some();
        if self.health.fence.set(fence) {
            if stopping {
                self.watches.resync_all();
                self.commits.notify_waiters();
                self.stop_fenced_tasks().await;
            } else {
                self.restart_after_fence();
            }
        }
        Ok(())
    }
}

async fn capable(discovery: &dyn super::catalog_consumer::ConsumerDiscovery) -> bool {
    time::timeout(
        Duration::from_secs(5),
        modules_declare(discovery, &BTreeSet::from(["prefrontal"]), CAPABILITY),
    )
    .await
    .unwrap_or(false)
}

pub(super) async fn run(
    handler: Weak<ProjectsHandler>,
    connector: Arc<SubcConnector>,
    stop: CancellationToken,
) {
    let discovery = SubcConsumers(connector.clone());
    tokio::join!(
        watch_keybook(&handler, &connector, &discovery, &stop),
        watch_registration(&handler, &discovery, &stop)
    );
}

async fn watch_keybook(
    handler: &Weak<ProjectsHandler>,
    connector: &SubcConnector,
    discovery: &SubcConsumers,
    stop: &CancellationToken,
) {
    let first_retry = Duration::from_secs(1);
    let mut delay = first_retry;
    loop {
        let subscribed = tokio::select! {
            _ = stop.cancelled() => return,
            result = time::timeout(MAX_RETRY, async {
                let consumer = connector.consumer().await.map_err(|_| first_retry)?;
                consumer.subscribe(
                    RouteTarget::ManagementSurface { module_id: "callosum".into() },
                    BindIdentity::new(MODULE_ID, "computer-removal"),
                    json!({"method": WATCH, "params": {}}).to_string().into_bytes(),
                    SubscribeOptions::default(),
                ).await.map_err(|error| match &error {
                    subc_client_rs::CallError::Module(body) if body.code == "unknown_method" => MAX_RETRY,
                    _ => delay,
                })
            }) => result.unwrap_or(Err(delay)),
        };
        let retry = match subscribed {
            Ok(mut watch) => {
                let first = tokio::select! {
                    _ = stop.cancelled() => return,
                    frame = time::timeout(MAX_RETRY, watch.events().recv()) => frame.ok().flatten(),
                };
                let mut next = first;
                while let Some(bytes) = next {
                    if let Some(observation) = decode(&bytes) {
                        let Some(handler) = handler.upgrade() else {
                            return;
                        };
                        let ready = if matches!(
                            observation,
                            RemovalObservation::Removed {
                                by: RemovedBy::OtherDevice,
                                ..
                            }
                        ) {
                            tokio::select! {
                                _ = stop.cancelled() => return,
                                ready = capable(discovery) => ready,
                            }
                        } else {
                            false
                        };
                        match handler.apply_removal_observation(observation, ready).await {
                            Ok(()) => delay = first_retry,
                            Err(error) => {
                                tracing::warn!(
                                    method = WATCH,
                                    code = error.code,
                                    "could not apply account removal notice"
                                );
                                break;
                            }
                        }
                    }
                    next = tokio::select! {
                        _ = stop.cancelled() => return,
                        frame = watch.events().recv() => frame,
                    };
                }
                delay
            }
            Err(wait) => wait,
        };
        tokio::select! {
            _ = stop.cancelled() => return,
            _ = time::sleep(retry) => delay = (delay * 2).min(MAX_RETRY),
        }
    }
}

async fn watch_registration(
    handler: &Weak<ProjectsHandler>,
    discovery: &dyn super::catalog_consumer::ConsumerDiscovery,
    stop: &CancellationToken,
) {
    let mut changes = handler
        .upgrade()
        .and_then(|handler| handler.provider_resolver.catalog_changes());
    loop {
        let Some(current) = handler.upgrade() else {
            return;
        };
        let pending = current
            .with_store(|store| Ok(store.removal_waits_for_capability()))
            .unwrap_or(false);
        let ready = pending
            && tokio::select! {
                _ = stop.cancelled() => return,
                ready = capable(discovery) => ready,
            };
        if ready {
            if let Err(error) = current
                .apply_removal_observation(RemovalObservation::AccountUnknown, true)
                .await
            {
                tracing::warn!(
                    code = error.code,
                    "could not start rest after Agent Coordination registered"
                );
            }
        }
        drop(current);
        tokio::select! {
            _ = stop.cancelled() => return,
            _ = time::sleep(Duration::from_secs(15)) => {},
            event = async {
                match &mut changes {
                    Some(changes) => changes.changed().await,
                    None => std::future::pending().await,
                }
            } => if event.is_err() { changes = None; },
        }
    }
}
