use super::{dependencies, InstallMembership, Work};
use crate::hub_identity_log::{SharedLog, TargetAppend};
use crate::hub_write::{new_op_id, params_digest, Replanned};
use crate::shared_write::{preview_local, HubPreview};
use crate::{catalog_sql, encode_result, invalid_params, HandlerError, ProjectsHandler, RouteKey};
use entorhinal_catalog::{names, record::MemoryRole, Kind};
use entorhinal_core::catalog_install_target::{
    InstallAdd, InstallEdit, InstallSelection, InstalledBy,
};
use entorhinal_core::catalog_remove::{require_root, Checked, Inputs, Plan, Request, Reset};
use entorhinal_core::hub_store::HubAttempt;
use entorhinal_core::RegistryStore;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::{sync::Arc, time::Duration};
use subc_protocol::Principal;
use tokio::time::{timeout_at, Instant};

pub(crate) use entorhinal_core::catalog_remove::OP as REMOVE;
pub(crate) const PREVIEW: &str = "catalog.remove_from_all_preview";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Read {
    package: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Write {
    package: String,
    plan_digest: String,
    request_key: String,
}

struct Planned {
    inputs: Inputs,
    selection: InstallSelection,
    plan: Plan,
    membership: InstallMembership,
}

impl Work {
    async fn plan_remove(
        &self,
        package: &str,
        now: i64,
        deadline: Instant,
    ) -> Result<Planned, HandlerError> {
        let before = self
            .db(|store| Ok(store.catalog_install_selection()?))
            .await?;
        require_root(&before, package)?;
        let edit = InstallEdit {
            remove: vec![package.into()],
            ..InstallEdit::default()
        };
        let removed = self.resolve_edit(&before, &edit, now, deadline).await?;
        if removed
            .selection
            .closure
            .iter()
            .any(|pin| pin.name == package)
        {
            let required = dependencies(&removed.selection, &removed.requires);
            return Err(HandlerError {
                code: "package_required".into(),
                message: "another root requires this package".into(),
                detail: Some(json!({"required_by":required[package]})),
            });
        }
        let membership = self.membership(deadline).await;
        let mut inputs = self
            .db({
                let membership = membership.clone();
                let next = removed.selection.clone();
                move |store| {
                    membership.with(store.hub_log_base()?.is_some(), |membership| {
                        Ok(store.catalog_remove_inputs(&next, membership)?)
                    })
                }
            })
            .await?;
        if inputs.before != before {
            return Err(super::Proposal::stale());
        }
        let mut resets: BTreeMap<String, Reset> = BTreeMap::new();
        let mut project_sources: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for row in &inputs.uses {
            if row["owner"] == "entorhinal" && row["user"]["kind"] == "project" {
                let project = row["user"]["id"].as_str().expect("counted project id");
                let name = row["package"].as_str().expect("counted package name");
                project_sources
                    .entry(project.into())
                    .or_default()
                    .insert(name.into());
            }
        }
        let mut selection = removed.selection;
        let holds_package = |selected: &InstallSelection, name: &str| {
            selected.closure.iter().any(|pin| pin.name == name)
        };
        let leaves_for = |selected: &InstallSelection, project: &str| {
            project_sources[project]
                .iter()
                .any(|name| !holds_package(selected, name))
        };
        for (project, default) in &inputs.defaults {
            if !leaves_for(&selection, project) {
                continue;
            }
            let mut reset = Reset {
                project: project.clone(),
                package: None,
                version: None,
            };
            if let Some(default) = default {
                if default.held
                    && default.package != package
                    && !holds_package(&selection, &default.package)
                {
                    let add = InstallEdit {
                        add: vec![InstallAdd {
                            name: default.package.clone(),
                            version: None,
                            ..InstallAdd::default()
                        }],
                        ..InstallEdit::default()
                    };
                    if let Ok(mut candidate) = self
                        .resolve_edit_holding(
                            &selection,
                            super::ResolutionEdit::Single(&add),
                            Some(&before),
                            now,
                            deadline,
                            false,
                        )
                        .await
                    {
                        // A replacement may keep a held dependency, but cannot require
                        // the removed root or make an accepted reset unnecessary.
                        if !holds_package(&candidate.selection, package)
                            && leaves_for(&candidate.selection, project)
                            && resets
                                .values()
                                .filter(|reset| reset.package.is_some())
                                .all(|reset| leaves_for(&candidate.selection, &reset.project))
                            && candidate
                                .selection
                                .pins
                                .iter_mut()
                                .find(|pin| pin.name == default.package)
                                .is_some_and(|pin| {
                                    if pin.kind == Kind::MemoryProfile
                                        && pin.role == Some(MemoryRole::Project)
                                        && candidate.candidates
                                            [&(pin.name.clone(), pin.version.clone())]
                                            .1
                                    {
                                        pin.installed_by = InstalledBy::Default;
                                        true
                                    } else {
                                        false
                                    }
                                })
                        {
                            selection = candidate.selection;
                        }
                    }
                }
                if let Some(pin) = selection.closure.iter().find(|pin| {
                    pin.name == default.package
                        && pin.kind == Kind::MemoryProfile
                        && pin.role == Some(MemoryRole::Project)
                }) {
                    reset.package = Some(pin.name.clone());
                    reset.version = Some(pin.version.clone());
                }
            }
            resets.insert(project.clone(), reset);
        }
        let leaving = before.leaving(&selection);
        inputs.uses.retain(|row| {
            row["package"]
                .as_str()
                .is_some_and(|name| leaving.contains(name))
        });
        inputs
            .defaults
            .retain(|project, _| leaves_for(&selection, project));
        let resets = resets
            .into_values()
            .filter(|reset| leaves_for(&selection, &reset.project))
            .collect();
        let plan = Plan::new(package, &inputs, &selection, resets);
        Ok(Planned {
            inputs,
            selection,
            plan,
            membership,
        })
    }
}

fn validate_name(package: &str) -> Result<(), HandlerError> {
    if package.starts_with(super::GITHUB) {
        super::github::valid_name(package).map(|_| ())
    } else if names::map_name(package).is_ok_and(|name| name.canonical == package) {
        Ok(())
    } else {
        Err(HandlerError::new(
            "invalid_params",
            "expected a canonical package name",
        ))
    }
}

fn removal_prompt(package: &str, uses: usize) -> String {
    let package = entorhinal_core::prompt_text::escape_prefix(package, 145);
    format!("Remove {package} from all computers ({uses} uses)")
}

#[test]
fn prompt_text_catalog_fleet_remove_escapes_package_name() {
    entorhinal_core::prompt_text::fixtures::assert_prompt(
        "Remove Sample Name from all computers (2 uses)",
        |name| removal_prompt(name, 2),
    );
}

impl ProjectsHandler {
    async fn prepare_fleet_removal(
        &self,
        shared: bool,
        request_key: Option<&str>,
        deadline: Instant,
    ) -> Result<(Option<Arc<dyn SharedLog>>, Option<HubAttempt>), HandlerError> {
        self.health.hub.require_not_seeding()?;
        if self
            .health
            .hub
            .movement
            .join_applying
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(HandlerError::new("hub_not_ready", "joining another hub"));
        }
        if !shared {
            return Ok((None, None));
        }
        let log = self.hub_shared_log.lock().unwrap().clone().ok_or_else(|| {
            HandlerError::new("hub_not_ready", "hub identity writer is not installed")
        })?;
        let attempt = match request_key {
            Some(key) => self.served_hub_sql().attempt(key, deadline).await?,
            None => None,
        };
        // A saved attempt already has a plan; only new plans need a fresh head.
        if attempt.is_none() {
            log.catch_up(deadline).await?;
        }
        Ok((Some(log), attempt))
    }

    pub(crate) async fn serve_remove_from_all(
        &self,
        method: &str,
        params: Value,
        route: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let preview = method == PREVIEW;
        let principal = self.admission_for(route).principal;
        if !(matches!(principal, Some(Principal::Direct))
            || preview && matches!(principal, Some(Principal::Reserved { .. })))
        {
            return Err(HandlerError::new(
                "caller_forbidden",
                "this route cannot remove packages from the fleet",
            ));
        }
        let deadline = received + Duration::from_secs(60);
        let work = self.install_work();
        if preview {
            let Read { package } = serde_json::from_value(params).map_err(invalid_params)?;
            validate_name(&package)?;
            let shared = self
                .served_hub_sql()
                .run(deadline, PREVIEW, |store| {
                    Ok(store.hub_log_base()?.is_some())
                })
                .await?;
            if shared {
                self.prepare_fleet_removal(true, None, Instant::now() + Duration::from_secs(8))
                    .await?;
            }
            let now = (self.clock)();
            let planned = timeout_at(deadline, work.plan_remove(&package, now, deadline))
                .await
                .map_err(|_| catalog_sql::expired(PREVIEW))??;
            planned.plan.check(None)?;
            return encode_result(json!(planned.plan));
        }
        let Write {
            package,
            plan_digest,
            request_key,
        } = serde_json::from_value(params).map_err(invalid_params)?;
        validate_name(&package)?;
        if request_key.is_empty()
            || request_key.len() > 256
            || !entorhinal_catalog::is_hex(&plan_digest, 64)
        {
            return Err(HandlerError::new(
                "invalid_params",
                "request_key and a SHA-256 plan_digest are required",
            ));
        }
        let request = Request {
            package,
            plan_digest,
        };
        let digest = params_digest(REMOVE, &json!(request))?;
        let sql = self.served_hub_sql();
        let (hub, cached) = sql
            .run(deadline, "remove_from_all_receipt", {
                let (key, digest) = (request_key.clone(), digest.clone());
                move |store| {
                    Ok((
                        store.hub_log_base()?.is_some(),
                        store.hub_local_reply(&key, &digest)?,
                    ))
                }
            })
            .await?;
        if let Some(reply) = cached {
            return Ok(reply);
        }
        let (log, attempt) = self
            .prepare_fleet_removal(hub, Some(&request_key), deadline)
            .await?;
        let guard = if attempt.is_none() {
            let now = (self.clock)();
            let planned = timeout_at(deadline, work.plan_remove(&request.package, now, deadline))
                .await
                .map_err(|_| catalog_sql::expired(REMOVE))??;
            planned.plan.check(Some(&request.plan_digest))?;
            let summary = removal_prompt(&request.package, planned.plan.uses.len());
            Some(
                self.confirm_catalog_install(route, received, &summary, REMOVE)
                    .await?,
            )
        } else {
            None
        };

        let now = (self.clock)();
        let deadline = Instant::now() + Duration::from_secs(60);
        let reply = if let Some(log) = log {
            let confirmed = Arc::new(Confirmed {
                work,
                key: request_key,
                digest,
                now,
            });
            let (expected, body, local) = if let Some(attempt) = attempt {
                (attempt.write.expected, json!({"op": REMOVE}), None)
            } else {
                log.catch_up(deadline).await?;
                let expected = log.applied(deadline).await?;
                match timeout_at(deadline, confirmed.preview(request, new_op_id()?, deadline))
                    .await
                    .map_err(|_| catalog_sql::expired(REMOVE))??
                {
                    HubPreview::Shared(body, local) => (expected, body, Some(local)),
                    HubPreview::Local(reply) => return Ok(reply),
                }
            };
            let state = confirmed.clone();
            log.append_target(
                TargetAppend {
                    key: &confirmed.key,
                    digest: &confirmed.digest,
                    expected,
                    body,
                    continuation: local.as_deref(),
                    replan: Arc::new(move |saved, id, deadline| {
                        let state = state.clone();
                        Box::pin(async move {
                            let request = serde_json::from_value(saved["request"].clone())
                                .map_err(invalid_params)?;
                            Ok(
                                match timeout_at(deadline, state.preview(request, id, deadline))
                                    .await
                                    .map_err(|_| catalog_sql::expired(REMOVE))?
                                {
                                    Ok(HubPreview::Shared(body, local)) => {
                                        Replanned::WithLocal(body, local)
                                    }
                                    Ok(HubPreview::Local(_)) => {
                                        Replanned::Refused(HandlerError::new(
                                            "already_applied",
                                            "catalog removal is already applied",
                                        ))
                                    }
                                    Err(error) => Replanned::Refused(error),
                                },
                            )
                        })
                    }),
                },
                deadline,
            )
            .await?
        } else {
            let planned = timeout_at(deadline, work.plan_remove(&request.package, now, deadline))
                .await
                .map_err(|_| catalog_sql::expired(REMOVE))??;
            let writer = timeout_at(deadline, self.writer.clone().lock_owned())
                .await
                .map_err(|_| catalog_sql::expired(REMOVE))?;
            sql.run(deadline, "remove_from_all_local", move |store| {
                let _writer = writer;
                if store.identity_log_status()?.state != "disabled" {
                    return Err(HandlerError::new(
                        "hub_not_ready",
                        "catalog removal requires the installed hub log",
                    ));
                }
                planned.write(store, request, &request_key, &digest, now)
            })
            .await?
        };
        drop(guard);
        self.commits.notify_waiters();
        self.record_mutation(Ok(reply))
    }
}

impl Planned {
    fn write(
        self,
        store: &RegistryStore,
        request: Request,
        key: &str,
        digest: &str,
        now: i64,
    ) -> Result<Vec<u8>, HandlerError> {
        self.membership
            .with(store.hub_log_base()?.is_some(), |membership| {
                Ok(store.with_principal("direct").catalog_remove_from_all(
                    Checked {
                        request,
                        key,
                        request_digest: digest,
                        inputs: self.inputs,
                        plan: self.plan,
                        selection: self.selection,
                        membership,
                    },
                    now,
                )?)
            })
    }
}

struct Confirmed {
    work: Work,
    key: String,
    digest: String,
    now: i64,
}

impl Confirmed {
    async fn preview(
        &self,
        request: Request,
        id: String,
        deadline: Instant,
    ) -> Result<HubPreview, HandlerError> {
        let plan = self
            .work
            .plan_remove(&request.package, self.now, deadline)
            .await?;
        plan.plan.check(Some(&request.plan_digest))?;
        let key = self.key.clone();
        let digest = self.digest.clone();
        let now = self.now;
        self.work
            .db(move |store| {
                preview_local(&store, &id, None, None, now, || {
                    plan.write(&store, request, &key, &digest, now)
                })
            })
            .await
    }
}
