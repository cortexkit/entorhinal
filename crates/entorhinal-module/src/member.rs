//! Names this computer in the shared registry: `member.set_name` for the
//! operator, and a background sync that takes the computer name Callosum
//! reports. Whichever of the two changed last wins.

use std::{
    sync::{atomic::Ordering, Arc, Mutex},
    time::Duration,
};

use entorhinal_core::{shared_entry::MemberName, RegistryStore};
use serde::Deserialize;
use serde_json::Value;
use subc_protocol::Principal;
use tokio::{sync::Notify, time::Instant};

use crate::{
    hub_identity_log::SharedLog,
    hub_membership::peers::{account_name, IdentityRead},
    hub_write::HubSql,
    HandlerError, HealthGauges, ProjectsHandler,
};

pub(crate) const SET_NAME: &str = "member.set_name";
const SYNC_PERIOD: Duration = Duration::from_secs(60);
const SYNC_DEADLINE: Duration = Duration::from_secs(25);
/// Until the shared registry is ready, try again after this long, doubling up
/// to `SYNC_PERIOD`, so a restart doesn't delay the first sync by a minute.
const NOT_READY_RETRY: Duration = Duration::from_secs(1);

pub(crate) fn admit(principal: Option<&Principal>) -> Result<(), HandlerError> {
    if !matches!(principal, Some(Principal::Direct)) {
        return Err(HandlerError::new(
            "caller_forbidden",
            "member.set_name requires Direct",
        ));
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Params {
    display_name: String,
}

/// The trimmed name if it can be a member name: 1 to 64 characters.
pub(crate) fn valid_name(name: &str) -> Option<String> {
    let name = name.trim();
    (1..=64)
        .contains(&name.chars().count())
        .then(|| name.to_owned())
}

pub(crate) fn prepare(store: &RegistryStore, params: Value) -> Result<MemberName, HandlerError> {
    let params: Params = serde_json::from_value(params)
        .map_err(|e| HandlerError::new("invalid_request", e.to_string()))?;
    let display_name = valid_name(&params.display_name).ok_or_else(|| {
        HandlerError::new(
            "display_name_invalid",
            "display name must have 1 to 64 characters after trimming",
        )
    })?;
    match store.identity_log_status()?.state.as_str() {
        "disabled" => {
            return Err(HandlerError::new(
                "identity_log_disabled",
                "enable the identity log before naming this member",
            ))
        }
        "enabling" | "joining" => {
            return Err(HandlerError::new(
                "identity_log_enabling",
                "identity log bootstrap is in progress",
            ))
        }
        _ => {}
    }
    let author = store.persisted_self_author()?.ok_or_else(|| {
        HandlerError::new(
            "self_author_unknown",
            "this member has not learned its own author",
        )
    })?;
    Ok(MemberName {
        author,
        display_name,
    })
}

/// Takes the computer name Callosum reports as this computer's member name.
pub(crate) struct NameSync {
    pub(crate) callosum: Arc<dyn IdentityRead>,
    sql: HubSql,
    log: Arc<Mutex<Option<Arc<dyn SharedLog>>>>,
    health: Arc<HealthGauges>,
    commits: Arc<Notify>,
    clock: fn() -> i64,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SyncPass {
    /// This computer can't name itself in the shared registry right now.
    NotReady,
    /// Callosum has no usable name, or it was already taken into account.
    Unchanged,
    /// The member name already matched, so Callosum's name was only saved, or
    /// another write took that name into account during this pass.
    Recorded,
    Published,
}

impl ProjectsHandler {
    pub(crate) fn member_name_sync(&self) -> NameSync {
        NameSync {
            callosum: self.callosum_identity.clone(),
            sql: self.hub_sql(),
            log: self.hub_shared_log.clone(),
            health: self.health.clone(),
            commits: self.commits.clone(),
            clock: self.clock,
        }
    }

    pub(crate) fn start_member_name_sync(&self) {
        if self.health.origin.is_foreign() {
            return;
        }
        let mut task = self.member_name_sync_task.lock().unwrap();
        if task.is_none() {
            *task = Some(tokio::spawn(self.member_name_sync().run()));
        }
    }

    /// An append cut off here keeps its saved attempt, which the next run
    /// settles from the log.
    pub(crate) async fn stop_member_name_sync(&self) {
        let task = self.member_name_sync_task.lock().unwrap().take();
        if let Some(task) = task {
            task.abort();
            let _ = task.await;
            self.hub_sql.wait().await;
        }
    }
}

impl NameSync {
    async fn run(self) {
        let mut retry = NOT_READY_RETRY;
        while self.sql.available() {
            let wait = match self.sync().await {
                Ok(SyncPass::NotReady) => {
                    let wait = retry;
                    retry = (retry * 2).min(SYNC_PERIOD);
                    wait
                }
                Ok(_) => SYNC_PERIOD,
                Err(error) => {
                    tracing::debug!(code = %error.code, message = %error.message, "member name sync will retry");
                    SYNC_PERIOD
                }
            };
            tokio::time::sleep(wait).await;
        }
    }

    pub(crate) async fn sync(&self) -> Result<SyncPass, HandlerError> {
        let movement = &self.health.hub.movement;
        if self.health.origin.is_foreign()
            || movement.moves_held()
            || movement.join_target().is_some()
            || self.health.hub_membership.load(Ordering::Acquire) == 0
        {
            return Ok(SyncPass::NotReady);
        }
        let Some(log) = self.log.lock().unwrap().clone() else {
            return Ok(SyncPass::NotReady);
        };
        let deadline = Instant::now() + SYNC_DEADLINE;
        let saved = self
            .sql
            .run(deadline, "read member name sync", |store| {
                if store.is_foreign()
                    || store.identity_log_status()?.state != "enabled"
                    || store.hub_log_base()?.is_none()
                {
                    return Ok(None);
                }
                Ok(Some(store.member_name_sync()?).filter(|saved| saved.author.is_some()))
            })
            .await?;
        let Some(saved) = saved else {
            return Ok(SyncPass::NotReady);
        };
        let Some(name) = account_name(self.callosum.as_ref()).await else {
            return Ok(SyncPass::Unchanged);
        };
        if saved.last_seen_callosum_name.as_ref() == Some(&name) {
            return Ok(SyncPass::Unchanged);
        }
        let pass = crate::shared_write::write_synced_member_name(
            log.as_ref(),
            &self.sql,
            name,
            (self.clock)(),
            deadline,
        )
        .await?;
        if pass == SyncPass::Published {
            self.commits.notify_waiters();
        }
        Ok(pass)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{tests::scratch_descriptor, ProjectsHandler, RouteAdmission, WireRequest};
    use serde_json::json;
    use tokio::time::{timeout, Duration, Instant};

    #[tokio::test]
    async fn member_name_sync_does_not_start_for_a_foreign_store() {
        let (dir, descriptor) = scratch_descriptor("name-sync-foreign");
        let store = RegistryStore::open(&descriptor).unwrap();
        store.check_store_origin(Some("old-computer"), 1).unwrap();
        let handler = ProjectsHandler::with_runtime("names".into(), || 700);
        let origin = &handler.health.origin;
        origin.set_daemon(Some("new-computer".into()));
        origin.check(&store).unwrap();
        *handler.store.lock().unwrap() = Some(store.clone());

        handler.start_member_name_sync();
        assert!(handler.member_name_sync_task.lock().unwrap().is_none());

        store.adopt_store("new-computer", false, 2).unwrap();
        origin.check(&store).unwrap();
        handler.start_member_name_sync();
        assert!(handler.member_name_sync_task.lock().unwrap().is_some());
        handler.stop_member_name_sync().await;
        assert!(handler.member_name_sync_task.lock().unwrap().is_none());

        *handler.store.lock().unwrap() = None;
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn s3_name_refusals_precede_decode_writer_and_engram_in_order() {
        let (dir, descriptor) = scratch_descriptor("name-refusals");
        let handler = ProjectsHandler::with_runtime("names".into(), || 700);
        let store = RegistryStore::open(&descriptor).unwrap();
        *handler.store.lock().unwrap() = Some(store.clone());
        let route = (30, 1);
        let _writer = handler.writer.lock().await;
        for (flow, principal, state, params, expected) in [
            (
                Some("flow"),
                None,
                "disabled",
                json!({}),
                "flow_scope_not_admitted",
            ),
            (
                None,
                Some(Principal::Reserved {
                    module_id: "prefrontal".into(),
                }),
                "disabled",
                json!({}),
                "caller_forbidden",
            ),
            (None, None, "disabled", json!({}), "caller_forbidden"),
            (
                None,
                Some(Principal::Direct),
                "disabled",
                json!({}),
                "invalid_request",
            ),
            (
                None,
                Some(Principal::Direct),
                "disabled",
                json!({"display_name":"Studio","author":"01".repeat(16)}),
                "invalid_request",
            ),
            (
                None,
                Some(Principal::Direct),
                "disabled",
                json!({"display_name":3}),
                "invalid_request",
            ),
            (
                None,
                Some(Principal::Direct),
                "disabled",
                json!({"display_name":"  "}),
                "display_name_invalid",
            ),
            (
                None,
                Some(Principal::Direct),
                "disabled",
                json!({"display_name":"x".repeat(65)}),
                "display_name_invalid",
            ),
            (
                None,
                Some(Principal::Direct),
                "disabled",
                json!({"display_name":"Studio"}),
                "identity_log_disabled",
            ),
            (
                None,
                Some(Principal::Direct),
                "enabling",
                json!({"display_name":"Studio"}),
                "identity_log_enabling",
            ),
            (
                None,
                Some(Principal::Direct),
                "joining",
                json!({"display_name":"Studio"}),
                "identity_log_enabling",
            ),
            (
                None,
                Some(Principal::Direct),
                "enabled",
                json!({"display_name":"Studio"}),
                "self_author_unknown",
            ),
        ] {
            handler.route_admissions().insert(
                route,
                RouteAdmission {
                    principal,
                    flow_id: flow.map(str::to_string),
                    ..RouteAdmission::default()
                },
            );
            store
                .apply_entry("identity_log.enable", "{}", "test", None, |tx| {
                    tx.execute("UPDATE identity_log_state SET state=?1", [state])?;
                    Ok(())
                })
                .unwrap();
            let result = timeout(
                Duration::from_secs(1),
                handler.write_wait(
                    WireRequest {
                        method: SET_NAME.into(),
                        params,
                    },
                    route,
                    Instant::now(),
                ),
            )
            .await;
            assert_eq!(
                result
                    .expect("refusal must not queue for writer")
                    .unwrap_err()
                    .code,
                expected
            );
            assert_eq!(store.identity_log_status().unwrap().pending_write_count, 0);
        }
        *handler.store.lock().unwrap() = None;
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
