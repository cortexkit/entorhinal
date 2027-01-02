use std::{collections::BTreeSet, sync::Arc, time::Duration};

use entorhinal_core::{
    catalog_use::{Membership, Request, UserKind, WriteContext, ENTRY_OP},
    RegistryStore,
};
use serde::Deserialize;
use serde_json::{json, Value};
use subc_protocol::Principal;
use tokio::time::{timeout_at, Instant};

use crate::{
    catalog_sql, encode_result,
    hub_identity_log::LocalReplan,
    hub_residence::{with_claim_context, Residence},
    hub_write::{new_op_id, params_digest, Replanned},
    invalid_params,
    shared_write::{preview_local, HubPreview},
    HandlerError, ProjectsHandler, RouteKey,
};

pub(super) const SET: &str = "catalog.use_set";
pub(super) const CLEAR: &str = "catalog.use_clear";
pub(super) const SYNC: &str = "catalog.use_sync";
pub(super) const USED_BY: &str = "catalog.used_by";
const ALREADY_APPLIED: &str = "already_applied";

pub(super) fn handles(method: &str) -> bool {
    matches!(method, SET | CLEAR | SYNC | USED_BY)
}

fn forbidden() -> HandlerError {
    HandlerError::new("caller_forbidden", "this route cannot report package uses")
}

fn decode(method: &str, mut params: Value) -> Result<(String, Request), HandlerError> {
    let fields = params
        .as_object_mut()
        .ok_or_else(|| HandlerError::new("invalid_params", "expected package use fields"))?;
    let key = fields
        .remove("request_key")
        .and_then(|key| key.as_str().map(str::to_owned))
        .filter(|key| !key.is_empty())
        .ok_or_else(|| HandlerError::new("invalid_request", "request_key must be nonempty"))?;
    let action = match method {
        SET => "set",
        CLEAR => "clear",
        SYNC => "sync",
        _ => unreachable!("not a catalog use write"),
    };
    if fields.insert("action".into(), json!(action)).is_some() {
        return Err(HandlerError::new(
            "invalid_params",
            "unexpected action field",
        ));
    }
    Ok((key, serde_json::from_value(params).map_err(invalid_params)?))
}

struct HubReport {
    residence: Option<Arc<Residence>>,
    key: String,
    digest: String,
    incarnation: String,
    now: i64,
}

impl HubReport {
    fn preview(
        &self,
        store: &RegistryStore,
        request: Request,
        id: &str,
    ) -> Result<HubPreview, HandlerError> {
        let members = |position| {
            self.residence
                .as_ref()
                .map_or_else(BTreeSet::new, |r| r.use_member_ids(position))
        };
        let agents: BTreeSet<_> = request
            .users()
            .filter(|u| u.kind == UserKind::Agent && request.follows_agent())
            .map(|u| u.id.clone())
            .collect();
        let principal = format!("reserved:{}", request.owner());
        let result = preview_local(store, id, None, None, self.now, || {
            with_claim_context(self.residence.as_deref(), true, |claim| {
                Ok(store.with_principal(&principal).catalog_report_uses(
                    request,
                    &self.key,
                    &self.digest,
                    WriteContext {
                        membership: Membership::Shared(&members),
                        claim,
                        incarnation: &self.incarnation,
                    },
                    self.now,
                )?)
            })
        })?;
        Ok(match result {
            HubPreview::Shared(body, local) => HubPreview::Shared(
                body,
                Box::new(local.with_catalog_use_agents(agents.into_iter().collect())),
            ),
            reply => reply,
        })
    }

    fn replan(self: Arc<Self>) -> LocalReplan {
        Arc::new(move |store, saved, id| {
            let request =
                serde_json::from_value(saved["request"].clone()).map_err(invalid_params)?;
            Ok(match self.preview(store, request, id) {
                Ok(HubPreview::Shared(body, local)) => Replanned::WithLocal(body, local),
                Ok(HubPreview::Local(_)) => Replanned::Refused(HandlerError::new(
                    ALREADY_APPLIED,
                    "package uses already match the report",
                )),
                Err(error) => Replanned::Refused(error),
            })
        })
    }
}

pub(super) fn replan(
    residence: Arc<Residence>,
    key: String,
    digest: String,
    incarnation: String,
    now: i64,
) -> LocalReplan {
    Arc::new(HubReport {
        residence: Some(residence),
        key,
        digest,
        incarnation,
        now,
    })
    .replan()
}

impl ProjectsHandler {
    pub(super) async fn serve_catalog_use(
        &self,
        method: &str,
        params: Value,
        route: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let deadline = received + Duration::from_secs(25);
        let admission = self.admission_for(route);
        let sql = self.served_hub_sql();
        if method == USED_BY {
            if !matches!(
                admission.principal,
                Some(Principal::Direct | Principal::Reserved { .. })
            ) {
                return Err(forbidden());
            }
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct Read {
                package: String,
            }
            let Read { package } = serde_json::from_value(params).map_err(invalid_params)?;
            let residence = self.residence();
            let local_box = if residence.is_none() {
                self.catalog_use_local_box(deadline).await
            } else {
                None
            };
            let (shared, mut result) = sql
                .run(deadline, "catalog_used_by", move |store| {
                    let members = |position| {
                        residence
                            .as_ref()
                            .map_or_else(BTreeSet::new, |r| r.use_member_ids(position))
                    };
                    let shared = store.hub_log_base()?.is_some();
                    let membership = if shared {
                        Membership::Shared(&members)
                    } else {
                        Membership::Local(local_box.as_deref())
                    };
                    Ok((shared, store.catalog_used_by(&package, membership)?))
                })
                .await?;
            if shared && self.catalog_uses_behind() {
                result["uses_behind"] = json!(true);
            }
            return encode_result(result);
        }

        if !admission.is_unscoped_local() {
            return Err(forbidden());
        }
        let Some(Principal::Reserved { module_id }) = admission.principal else {
            return Err(forbidden());
        };
        if !matches!(
            module_id.as_str(),
            "basal" | "prefrontal" | "plexus" | "cerebellum"
        ) {
            return Err(forbidden());
        }
        let (key, request) = decode(method, params)?;
        if request.owner() == "entorhinal" || request.users().any(|u| u.kind == UserKind::Kind) {
            return Err(forbidden());
        }
        if request.owner() != module_id {
            return Err(HandlerError {
                code: "owner_mismatch".into(),
                message: "owner must match the reporting module".into(),
                detail: Some(json!({"owner":request.owner(),"caller":module_id})),
            });
        }
        let digest = params_digest(ENTRY_OP, &json!(request))?;
        let _reporting = timeout_at(deadline, self.catalog_use_writer.lock())
            .await
            .map_err(|_| catalog_sql::expired(method))?;
        let writer = timeout_at(deadline, self.writer.clone().lock_owned())
            .await
            .map_err(|_| catalog_sql::expired(method))?;
        let hub = sql
            .run(deadline, "catalog_use_backend", |store| {
                Ok(store.hub_log_base()?.is_some())
            })
            .await?;
        let lookup = key.clone();
        let hash = digest.clone();
        if let Some(reply) = sql
            .run(deadline, "catalog_use_receipt", move |store| {
                Ok(store.hub_local_reply(&lookup, &hash)?)
            })
            .await?
        {
            return Ok(reply);
        }
        if self
            .health
            .hub
            .movement
            .join_applying
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(HandlerError::new("hub_not_ready", "joining another hub"));
        }
        self.health.hub.require_not_seeding()?;
        let incarnation = self.incarnation.clone();
        let now = (self.clock)();
        let reply = if !hub {
            let local_box = if request.users().any(|user| user.kind == UserKind::Computer) {
                self.catalog_use_local_box(deadline).await
            } else {
                None
            };
            sql.run(deadline, "catalog_use_local", move |store| {
                let _writer = writer;
                let state = store.identity_log_status()?.state;
                if state != "disabled" {
                    return Err(HandlerError::new(
                        "hub_not_ready",
                        "catalog uses require the installed hub log",
                    ));
                }
                Ok(store
                    .with_principal(&format!("reserved:{module_id}"))
                    .catalog_report_uses(
                        request,
                        &key,
                        &digest,
                        WriteContext {
                            membership: Membership::Local(local_box.as_deref()),
                            claim: None,
                            incarnation: &incarnation,
                        },
                        now,
                    )?)
            })
            .await?
        } else {
            drop(writer);
            let log = self.hub_shared_log.lock().unwrap().clone().ok_or_else(|| {
                HandlerError::new("hub_not_ready", "hub identity writer is not installed")
            })?;
            let report = Arc::new(HubReport {
                residence: self.residence(),
                key: key.clone(),
                digest: digest.clone(),
                incarnation,
                now,
            });
            let (expected, body, local) = if let Some(attempt) = sql.attempt(&key, deadline).await?
            {
                (attempt.write.expected, json!({"op":ENTRY_OP}), None)
            } else {
                log.catch_up(deadline).await?;
                let expected = log.applied(deadline).await?;
                let plan = report.clone();
                match sql
                    .run(deadline, "catalog_use_preview", move |store| {
                        plan.preview(store, request, &new_op_id()?)
                    })
                    .await?
                {
                    HubPreview::Shared(body, local) => (expected, body, Some(local)),
                    HubPreview::Local(reply) => return Ok(reply),
                }
            };
            match log
                .append_local(
                    &key,
                    &digest,
                    expected,
                    body,
                    local.as_deref(),
                    report.replan(),
                    deadline,
                )
                .await
            {
                Err(error) if error.code == ALREADY_APPLIED => {
                    sql.run(deadline, "catalog_use_noop", move |store| {
                        store.hub_local_reply(&key, &digest)?.ok_or(error)
                    })
                    .await?
                }
                result => result?,
            }
        };
        self.commits.notify_waiters();
        self.record_mutation(Ok(reply))
    }

    pub(super) fn catalog_uses_behind(&self) -> bool {
        // The tail is linked only once it has applied the head it saw on
        // connection. This does not tell us whether every peer has reported.
        !self
            .hub_shared_log
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|log| log.linked())
    }

    pub(super) async fn catalog_use_local_box(&self, deadline: Instant) -> Option<String> {
        let switch = self.hub_switch.as_ref()?;
        timeout_at(deadline, switch.local_box(deadline))
            .await
            .ok()?
            .ok()
    }
}
