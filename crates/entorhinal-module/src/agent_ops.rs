//! Serves agent identity mutations. Who may call them is decided in
//! `ProjectsHandler::admit`, or by the served path's operator confirmation;
//! this module routes admitted requests to
//! `entorhinal-core`, which owns request decoding, request-key caching, the
//! one-time import that hands agent identity over from core, and every
//! identity rule.

use entorhinal_core::agent::retirement::{RetirementPlan, DISPOSE_MANY};
use entorhinal_core::agent::AgentMutationError;
use entorhinal_core::agent::{AvatarManifestPlan, OperatorApproval};
use serde_json::Value;

use super::RouteKey;
use super::{HandlerError, ProjectsHandler, RouteAdmission};
use async_trait::async_trait;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, OnceLock},
};
use subc_client_rs::{ModuleHandle, OperatorConfirmError as SdkConfirmError, OperatorQuestion};

pub(super) const CONFIRMABLE_METHODS: &[&str] = &[
    "project.set_domain",
    "assign_workspace",
    "upgrade_implicit",
    "seed_import",
    "agent.repair_workspaces",
    "agent.apply_avatar_manifest",
    "agent.create",
    "agent.rename",
    "agent.set_avatar",
    "agent.dispose",
    DISPOSE_MANY,
    "agent.update_tag",
    "agent.set_labels",
    "agent.set_supervisor",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OperatorConfirmError {
    Declined,
    /// Nobody was asked, because the last question was cancelled moments ago.
    DeclinedRecently {
        retry_after_ms: Option<u64>,
    },
    PresenceUnavailable,
    PresenceUnavailableWithReason(&'static str),
    PresenceUnsupportedPlatform,
    Unsupported,
}

pub(super) const CONFIRMATION_UNAVAILABLE_MESSAGE: &str =
    "Not changed. Verifying it's you didn't complete.";

pub(super) const OPERATOR_DECLINED_MESSAGE: &str = "Not changed. You declined Verify it's you.";

const OPERATOR_BACKOFF_MESSAGE: &str =
    "Not changed. Verify it's you was just cancelled. Wait a moment, then try again.";

#[async_trait]
pub(super) trait OperatorConfirmer: Send + Sync {
    async fn confirm_operator(
        &self,
        summary: &str,
        route: RouteKey,
    ) -> Result<(), OperatorConfirmError>;

    /// The same question, also as a phrase for the person's language.
    async fn ask_operator(
        &self,
        summary: &str,
        _words: Option<Value>,
        route: RouteKey,
    ) -> Result<(), OperatorConfirmError> {
        self.confirm_operator(summary, route).await
    }

    // Test confirmers can answer named operations like a plain confirmation.
    async fn confirm_operation(
        &self,
        summary: &str,
        route: RouteKey,
        _operation: &str,
    ) -> Result<(), OperatorConfirmError> {
        self.confirm_operator(summary, route).await
    }
}

/// Uses the serving connection and the caller's live bind handle. The channel
/// and epoch alone cannot recreate the SDK's private connection identity.
pub(super) struct DaemonConfirmer {
    module: OnceLock<ModuleHandle>,
    admissions: Arc<Mutex<HashMap<RouteKey, RouteAdmission>>>,
}

impl DaemonConfirmer {
    pub(super) fn new(admissions: Arc<Mutex<HashMap<RouteKey, RouteAdmission>>>) -> Self {
        Self {
            module: OnceLock::new(),
            admissions,
        }
    }

    /// Install before polling the serve future, so no request can arrive before
    /// its confirmation connection is ready.
    pub(super) fn set_module_handle(&self, handle: ModuleHandle) {
        assert!(self.module.set(handle).is_ok(), "module handle already set");
    }

    async fn confirm(
        &self,
        question: OperatorQuestion,
        route: RouteKey,
    ) -> Result<(), OperatorConfirmError> {
        let module = self.module.get().ok_or(OperatorConfirmError::Unsupported)?;
        let handle = self
            .admissions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&route)
            .and_then(|admission| admission.handle)
            .ok_or(OperatorConfirmError::Declined)?;
        // Await directly: the outer deadline or route closure must drop the
        // SDK future, which withdraws the daemon's outstanding prompt.
        map_operator_confirmation(module.ask_operator(question, &handle).await.map(drop))
    }
}

#[async_trait]
impl OperatorConfirmer for DaemonConfirmer {
    async fn confirm_operator(
        &self,
        summary: &str,
        route: RouteKey,
    ) -> Result<(), OperatorConfirmError> {
        self.confirm(OperatorQuestion::new(summary), route).await
    }

    async fn ask_operator(
        &self,
        summary: &str,
        words: Option<Value>,
        route: RouteKey,
    ) -> Result<(), OperatorConfirmError> {
        let mut question = OperatorQuestion::new(summary);
        if let Some(words) = words {
            // The SDK leaves these out for a service that doesn't read phrases.
            question = question.words(words);
        }
        self.confirm(question, route).await
    }

    async fn confirm_operation(
        &self,
        summary: &str,
        route: RouteKey,
        operation: &str,
    ) -> Result<(), OperatorConfirmError> {
        self.confirm(OperatorQuestion::new(summary).operation(operation), route)
            .await
    }
}

fn map_operator_confirmation(
    result: Result<(), SdkConfirmError>,
) -> Result<(), OperatorConfirmError> {
    match result {
        Ok(()) => Ok(()),
        Err(SdkConfirmError::Declined) => Err(OperatorConfirmError::Declined),
        Err(SdkConfirmError::Backoff { retry_after_ms }) => {
            Err(OperatorConfirmError::DeclinedRecently { retry_after_ms })
        }
        Err(SdkConfirmError::Unsupported) => Err(OperatorConfirmError::Unsupported),
        Err(SdkConfirmError::PresenceUnsupportedPlatform) => {
            Err(OperatorConfirmError::PresenceUnsupportedPlatform)
        }
        Err(SdkConfirmError::PresenceTimedOut) => Err(
            OperatorConfirmError::PresenceUnavailableWithReason("timeout"),
        ),
        Err(SdkConfirmError::PresenceSetupRequired) => Err(
            OperatorConfirmError::PresenceUnavailableWithReason("operator_prompt_setup_required"),
        ),
        Err(SdkConfirmError::PresenceAppOnly) => Err(
            OperatorConfirmError::PresenceUnavailableWithReason("app_only"),
        ),
        Err(SdkConfirmError::PresenceNoKey) => Err(
            OperatorConfirmError::PresenceUnavailableWithReason("no_key"),
        ),
        Err(SdkConfirmError::PresenceNotConnected) => Err(
            OperatorConfirmError::PresenceUnavailableWithReason("not_connected"),
        ),
        Err(SdkConfirmError::PresenceWithdrawn) => Err(
            OperatorConfirmError::PresenceUnavailableWithReason("withdrawn"),
        ),
        // The SDK drops unrecognized reasons and collapses several busy reasons.
        // Do not guess what the daemon sent.
        Err(_) => Err(OperatorConfirmError::PresenceUnavailable),
    }
}

/// The same reason as the daemon's own refusal has.
pub(super) fn backoff_detail(retry_after_ms: Option<u64>) -> Value {
    let mut detail = serde_json::json!({"reason": "backoff"});
    if let Some(wait) = retry_after_ms {
        detail["retry_after_ms"] = wait.into();
    }
    detail
}

impl From<OperatorConfirmError> for HandlerError {
    fn from(error: OperatorConfirmError) -> Self {
        let (code, message) = match error {
            OperatorConfirmError::Declined => ("operator_declined", OPERATOR_DECLINED_MESSAGE),
            OperatorConfirmError::DeclinedRecently { .. } => {
                ("operator_declined", OPERATOR_BACKOFF_MESSAGE)
            }
            OperatorConfirmError::PresenceUnavailable
            | OperatorConfirmError::PresenceUnavailableWithReason(_)
            | OperatorConfirmError::PresenceUnsupportedPlatform => (
                "operator_presence_unavailable",
                CONFIRMATION_UNAVAILABLE_MESSAGE,
            ),
            OperatorConfirmError::Unsupported => (
                "operator_presence_unavailable",
                "This computer's daemon can't ask you to verify it's you.",
            ),
        };
        let mut refusal = HandlerError::new(code, message);
        refusal.detail = match error {
            OperatorConfirmError::PresenceUnsupportedPlatform => {
                Some(serde_json::json!({"reason": "unsupported_platform"}))
            }
            OperatorConfirmError::PresenceUnavailableWithReason(reason) => {
                Some(serde_json::json!({"reason": reason}))
            }
            OperatorConfirmError::DeclinedRecently { retry_after_ms } => {
                Some(backoff_detail(retry_after_ms))
            }
            _ => None,
        };
        refusal
    }
}

pub(super) struct ConfirmationSlot {
    pub route: RouteKey,
    pub cancelled: tokio::sync::watch::Sender<bool>,
}

/// Exclusion lasts through the write, not just through the presence prompt.
/// Dropping an abandoned request releases it without trusting a late answer.
pub(super) struct ConfirmationGuard {
    slot: Arc<Mutex<Option<ConfirmationSlot>>>,
    pub cancelled: tokio::sync::watch::Receiver<bool>,
}
impl ConfirmationGuard {
    pub fn take(
        slot: &Arc<Mutex<Option<ConfirmationSlot>>>,
        route: RouteKey,
    ) -> Result<Self, HandlerError> {
        let mut current = slot.lock().unwrap_or_else(|e| e.into_inner());
        if current.is_some() {
            return Err(HandlerError::new(
                "operator_confirmation_busy",
                "another operator confirmation is outstanding",
            ));
        }
        let (tx, rx) = tokio::sync::watch::channel(false);
        *current = Some(ConfirmationSlot {
            route,
            cancelled: tx,
        });
        Ok(Self {
            slot: slot.clone(),
            cancelled: rx,
        })
    }
}
impl Drop for ConfirmationGuard {
    fn drop(&mut self) {
        self.slot.lock().unwrap_or_else(|e| e.into_inner()).take();
    }
}

pub(super) const SET_GITHUB_IDENTITY: &str = "agent.set_github_identity";

pub(super) const MUTATING_METHODS: &[&str] = &[
    "agent.repair_workspaces",
    "agent.apply_avatar_manifest",
    "agent.create",
    "agent.rename",
    "agent.update_tag",
    "agent.set_labels",
    "agent.set_avatar",
    SET_GITHUB_IDENTITY,
    "agent.set_supervisor",
    "agent.dispose",
    DISPOSE_MANY,
    "agent.merge",
    "agent.import",
];

impl From<AgentMutationError> for HandlerError {
    fn from(error: AgentMutationError) -> Self {
        if error.code == super::store_damage::CODE {
            return super::store_damage::refusal();
        }
        Self {
            code: error.code,
            message: error.message,
            detail: error.detail,
        }
    }
}

impl ProjectsHandler {
    pub(super) async fn apply_avatar_manifest(
        &self,
        params: Value,
        key: RouteKey,
        received: tokio::time::Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let admission = self.admission_for(key);
        super::refuse_flow_write("agent.apply_avatar_manifest", admission.flow_id.as_deref())?;
        if !matches!(admission.principal, Some(subc_protocol::Principal::Direct)) {
            super::authorize_write("agent.apply_avatar_manifest", admission.principal.as_ref())?;
        }
        let store = self.with_store(|s| Ok(s.clone()))?;
        let plan = store.plan_avatar_manifest(params)?;
        let mut report = plan.report();
        let pending = plan.pending();
        if pending.is_empty() {
            return self.attach_incarnation(super::encode_result(report)?);
        }
        let summary = plan.summary()?;
        let digest = plan.digest()?;
        let guard = self.confirm_agent_batch(&summary, key, received).await?;
        // AvatarBatchApproval authorizes the individual avatar writes below;
        // create it only after the operator has approved the complete plan.
        let approval = Arc::new(AvatarBatchApproval {
            plan,
            approval: OperatorApproval::for_avatar_manifest(summary, digest),
        });
        for index in pending {
            let cancelled =
                *guard.cancelled.borrow() || !self.route_admissions().contains_key(&key);
            let result = if cancelled {
                Err(OperatorConfirmError::Declined.into())
            } else {
                self.avatar_manifest_entry_wait(approval.clone(), index, key)
                    .await
            };
            let bytes = match result {
                Ok(bytes) => bytes,
                Err(mut error) => {
                    error.message = format!("{}\n{}", error.message, manifest_progress(&report));
                    error.detail = Some(serde_json::json!({"batch":report,"cause":error.detail}));
                    return Err(error);
                }
            };
            let reply: Value = serde_json::from_slice(&bytes)
                .map_err(|e| HandlerError::new("decode_failed", e.to_string()))?;
            report["written"]
                .as_array_mut()
                .unwrap()
                .push(reply["result"]["agent"].clone());
            report["remaining"].as_array_mut().unwrap().remove(0);
            report["applied"] = serde_json::json!(report["written"].as_array().unwrap().len());
            report["generation"] = reply["result"]["generation"].clone();
        }
        self.attach_incarnation(super::encode_result(report)?)
    }

    pub(super) async fn confirm_agent_batch(
        &self,
        summary: &str,
        key: RouteKey,
        received: tokio::time::Instant,
    ) -> Result<ConfirmationGuard, HandlerError> {
        let guard = ConfirmationGuard::take(&self.confirmation_slot, key)?;
        self.confirm_agent_batch_with_guard(summary, key, received, guard)
            .await
    }

    pub(super) async fn confirm_agent_batch_with_guard(
        &self,
        summary: &str,
        key: RouteKey,
        received: tokio::time::Instant,
        mut guard: ConfirmationGuard,
    ) -> Result<ConfirmationGuard, HandlerError> {
        if !self.route_admissions().contains_key(&key) {
            return Err(OperatorConfirmError::Declined.into());
        }
        let deadline = received + std::time::Duration::from_secs(270);
        tokio::select! {
            biased;
            _ = guard.cancelled.wait_for(|closed| *closed) => return Err(OperatorConfirmError::Declined.into()),
            result = tokio::time::timeout_at(deadline, self.operator_confirmer.confirm_operator(summary, key)) => {
                result.map_err(|_|HandlerError::from(OperatorConfirmError::Declined))??;
            }
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(OperatorConfirmError::Declined.into());
        }
        Ok(guard)
    }

    pub(super) async fn dispose_many(
        &self,
        params: Value,
        key: RouteKey,
        received: tokio::time::Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let admission = self.admission_for(key);
        super::refuse_flow_write(DISPOSE_MANY, admission.flow_id.as_deref())?;
        if !matches!(admission.principal, Some(subc_protocol::Principal::Direct)) {
            super::authorize_write(DISPOSE_MANY, admission.principal.as_ref())?;
        }
        let store = self.with_store(|s| Ok(s.clone()))?;
        let plan = store.plan_retirement(params)?;
        let pending = plan.pending();
        let mut report = plan.report();
        if pending.is_empty() {
            return self.attach_incarnation(super::encode_result(report)?);
        }
        let summary = plan.summary();
        let guard = self.confirm_agent_batch(&summary, key, received).await?;
        let approved = Arc::new(RetirementBatchApproval {
            plan,
            approval: OperatorApproval::new(summary),
        });
        // A stale refusal recorded after a hub compare-and-swap race remains
        // the answer for that entry key. A fresh batch skips already-gone agents.
        for index in pending {
            let result = if *guard.cancelled.borrow() || !self.route_admissions().contains_key(&key)
            {
                Err(OperatorConfirmError::Declined.into())
            } else {
                self.retirement_entry_wait(approved.clone(), index, key)
                    .await
            };
            let bytes = result.map_err(|mut error| {
                error.detail = Some(serde_json::json!({"batch":report,"cause":error.detail}));
                error
            })?;
            let reply: Value = serde_json::from_slice(&bytes)
                .map_err(|e| HandlerError::new("decode_failed", e.to_string()))?;
            report["agents"][index]["status"] = serde_json::json!("retired");
            report["agents"][index]["gone"] = reply["result"]["gone"].clone();
            report["generation"] = reply["result"]["generation"].clone();
        }
        self.attach_incarnation(super::encode_result(report)?)
    }

    // Serving installs the daemon connection; tests can install prompt stubs.
    pub(super) fn with_operator_confirmer(mut self, confirmer: Arc<dyn OperatorConfirmer>) -> Self {
        self.operator_confirmer = confirmer;
        self
    }
    /// Called only after `admit`, including on retries. Delegate the body intact
    /// so core's deny_unknown_fields runs before its request-key cache: a retry
    /// cannot bypass decoding or restore a removed residence/persona field.
    pub(super) fn agent_mutation(
        &self,
        method: &str,
        params: Value,
        principal: &str,
    ) -> Result<Vec<u8>, HandlerError> {
        let result = (|| {
            let store = self.health.store_refusal.lookup(&self.store, || {
                HandlerError::new("storage_unavailable", "Fonso identity storage is not ready")
            })?;
            let writer = store.with_principal(principal);
            let body = if method == "agent.import" {
                writer.agent_import(params, (self.clock)())
            } else {
                writer.agent_mutation(method, params, (self.clock)())
            }
            .map_err(HandlerError::from)?;
            // Cached generation belongs to the commit, but incarnation belongs
            // to the serving process. Never write the latter into the cache.
            let mut body: Value = serde_json::from_slice(&body)
                .map_err(|error| HandlerError::new("encode_failed", error.to_string()))?;
            body["result"]["incarnation"] = Value::String(self.incarnation.clone());
            serde_json::to_vec(&body)
                .map_err(|error| HandlerError::new("encode_failed", error.to_string()))
        })();
        self.record_mutation(result)
    }
}

/// Proof that the operator approved a validated avatar batch. Only the batch
/// confirmation path constructs it; the per-agent shared-write entry point
/// requires this type instead of trusting approval fields in a wire request.
pub(super) struct AvatarBatchApproval {
    plan: AvatarManifestPlan,
    approval: OperatorApproval,
}

impl AvatarBatchApproval {
    pub(super) fn entry_hub_request(&self, index: usize) -> Option<(&str, &str)> {
        self.plan.entry_hub_request(index)
    }

    pub(super) fn probe(
        &self,
        store: &entorhinal_core::RegistryStore,
        index: usize,
    ) -> Result<Option<Vec<u8>>, HandlerError> {
        self.plan.probe_entry(store, index).map_err(Into::into)
    }
    pub(super) fn apply(
        &self,
        store: &entorhinal_core::RegistryStore,
        index: usize,
        now: i64,
    ) -> Result<Vec<u8>, HandlerError> {
        store
            .with_principal("direct")
            .apply_avatar_manifest_entry(&self.plan, index, &self.approval, now)
            .map_err(Into::into)
    }
}

pub(super) struct RetirementBatchApproval {
    pub(super) plan: RetirementPlan,
    approval: OperatorApproval,
}

impl RetirementBatchApproval {
    pub(super) fn apply(
        &self,
        store: &entorhinal_core::RegistryStore,
        index: usize,
        now: i64,
    ) -> Result<Vec<u8>, HandlerError> {
        Ok(store.with_principal("direct").apply_retirement_entry(
            &self.plan,
            index,
            &self.approval,
            now,
        )?)
    }
}

fn manifest_progress(report: &Value) -> String {
    ["written", "remaining"]
        .into_iter()
        .map(|field| {
            let agents = report[field]
                .as_array()
                .into_iter()
                .flatten()
                .map(|agent| {
                    format!(
                        "{} ({})",
                        agent["name"].as_str().unwrap_or("?"),
                        agent["agent_id"].as_str().unwrap_or("?")
                    )
                })
                .collect::<Vec<_>>()
                .join(", ");
            format!(
                "{field}: {}",
                if agents.is_empty() { "none" } else { &agents }
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[cfg(test)]
pub(crate) mod tests {
    use std::{
        path::PathBuf,
        sync::atomic::{AtomicU64, Ordering},
    };

    use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
    use entorhinal_core::{RegisterRequest, RegistryStore};
    use serde::Deserialize;
    use serde_json::json;
    use subc_client_rs::HandlerOutcome;
    use subc_protocol::{ErrorBody, Principal};

    use super::*;
    use crate::{
        tests::{flow_stamp, reserved},
        RouteAdmission, RouteKey, WRITER_MODULE,
    };

    const OPERATOR: RouteKey = (30, 1);
    const CALLER: RouteKey = (31, 1);
    const DIRECT: RouteKey = (32, 1);
    const NOW: i64 = 700;
    const INCARNATION: &str = "0123456789abcdef";
    const A: &str = "agent_0000000000000001";
    static COUNTER: AtomicU64 = AtomicU64::new(0);

    pub(crate) struct Yes;
    #[async_trait]
    impl OperatorConfirmer for Yes {
        async fn confirm_operator(&self, _: &str, _: RouteKey) -> Result<(), OperatorConfirmError> {
            Ok(())
        }
    }

    struct ManifestConfirm(std::sync::Mutex<Vec<String>>);

    #[async_trait]
    impl OperatorConfirmer for ManifestConfirm {
        async fn confirm_operator(
            &self,
            summary: &str,
            _: RouteKey,
        ) -> Result<(), OperatorConfirmError> {
            self.0.lock().unwrap().push(summary.to_owned());
            Ok(())
        }
    }

    async fn served(f: &Fixture, route: RouteKey, method: &str, params: Value) -> HandlerOutcome {
        f.handler
            .handle_served_request(
                &serde_json::to_vec(&json!({"method":method,"params":params})).unwrap(),
                route,
            )
            .await
    }

    fn served_value(outcome: HandlerOutcome) -> Value {
        let HandlerOutcome::Response(body) = outcome else {
            panic!("expected response")
        };
        serde_json::from_slice::<Value>(&body).unwrap()["result"].clone()
    }

    #[tokio::test]
    async fn retirement_batch_prechecks_every_id_before_prompting_or_writing() {
        let mut f = Fixture::new();
        f.cut_over();
        let id = f.create("Ada", "ada");
        let confirmer = Arc::new(ManifestConfirm(Mutex::default()));
        f.handler.operator_confirmer = confirmer.clone();
        let before = f.head();
        let missing = "agent_9999999999999999";
        for (ids, code, message) in [
            (json!([id, missing]), "unknown_agent", missing),
            (json!([id, id]), "invalid_request", id.as_str()),
            (json!([]), "invalid_request", "1 to 50"),
            (json!(vec![&id; 51]), "invalid_request", "1 to 50"),
        ] {
            let params = json!({"agent_ids":ids,"request_key":"precheck"});
            let error = wire_error(served(&f, DIRECT, DISPOSE_MANY, params).await);
            assert_eq!(error.code, code);
            assert!(error.message.contains(message), "{error:?}");
        }
        assert!(confirmer.0.lock().unwrap().is_empty());
        assert_eq!(f.head(), before);
    }

    #[tokio::test]
    async fn retirement_batch_all_gone_reports_retired_and_merged_without_prompting() {
        let mut f = Fixture::new();
        f.cut_over();
        let retired = f.create("Ada", "ada");
        let merged = f.create("Grace", "grace");
        let target = f.create("Emmy", "emmy");
        f.success(
            "agent.dispose",
            json!({"agent_id":retired,"request_key":"retired"}),
        );
        f.success(
            "agent.merge",
            json!({"agent_id":merged,"into_agent_id":target,"request_key":"merged"}),
        );
        let confirmer = Arc::new(ManifestConfirm(Mutex::default()));
        f.handler.operator_confirmer = confirmer.clone();
        let before = f.head();
        let params = json!({"agent_ids":[merged, retired],"request_key":"all-gone"});
        let reply = served_value(served(&f, DIRECT, DISPOSE_MANY, params).await);
        let agents = reply["agents"].as_array().unwrap();
        assert_eq!(agents.len(), 2);
        assert_eq!(agents[0]["agent_id"], merged);
        assert_eq!(agents[0]["status"], "already retired");
        assert_eq!(agents[0]["gone"]["reason"], "merged");
        assert_eq!(agents[1]["agent_id"], retired);
        assert_eq!(agents[1]["status"], "already retired");
        assert_eq!(agents[1]["gone"]["reason"], "deleted");
        assert!(confirmer.0.lock().unwrap().is_empty());
        assert_eq!(f.head(), before);
    }

    struct ManifestDecline;
    #[async_trait]
    impl OperatorConfirmer for ManifestDecline {
        async fn confirm_operator(&self, _: &str, _: RouteKey) -> Result<(), OperatorConfirmError> {
            Err(OperatorConfirmError::Declined)
        }
    }

    #[tokio::test]
    async fn direct_avatar_declined_approval_writes_nothing() {
        let mut f = Fixture::new();
        f.cut_over();
        let id = f.create("Ada", "ada");
        f.handler.operator_confirmer = Arc::new(ManifestDecline);
        let mut params = f.params("agent.set_avatar", Some("declined"));
        params["agentId"] = json!(id);
        let before = f.head();
        assert_eq!(
            wire_error(served(&f, DIRECT, "agent.set_avatar", params).await).code,
            "operator_declined"
        );
        assert_eq!(f.head(), before);
    }

    #[tokio::test]
    async fn served_avatar_refuses_flow_routes_before_prompting() {
        let mut f = Fixture::new();
        f.cut_over();
        let id = f.create("Ada", "ada");
        let confirmer = Arc::new(ManifestConfirm(Mutex::default()));
        f.handler.operator_confirmer = confirmer.clone();
        let mut params = f.params("agent.set_avatar", Some("flow-avatar"));
        params["agentId"] = json!(id);
        let before = f.head();
        for principal in [Principal::Direct, reserved(WRITER_MODULE)] {
            f.bind(Some(principal), true);
            assert_eq!(
                wire_error(served(&f, CALLER, "agent.set_avatar", params.clone()).await).code,
                "flow_scope_not_admitted"
            );
        }
        assert_eq!(f.head(), before);
        assert!(confirmer.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn avatar_manifest_declined_approval_writes_nothing() {
        let mut f = Fixture::new();
        f.cut_over();
        let id = f.create("Ada", "ada");
        f.handler.operator_confirmer = Arc::new(ManifestDecline);
        let mut params = f.params("agent.apply_avatar_manifest", Some("declined"));
        params["entries"][0]["agent_id"] = json!(id);
        let before = f.head();
        assert_eq!(
            wire_error(served(&f, DIRECT, "agent.apply_avatar_manifest", params).await).code,
            "operator_declined"
        );
        assert_eq!(f.head(), before);
    }

    #[tokio::test]
    async fn avatar_manifest_requires_cutover_before_prompt() {
        let mut f = Fixture::new();
        let confirmer = Arc::new(ManifestConfirm(std::sync::Mutex::new(vec![])));
        f.handler.operator_confirmer = confirmer.clone();
        let params = f.params("agent.apply_avatar_manifest", Some("before-cutover"));
        assert_eq!(
            wire_error(served(&f, DIRECT, "agent.apply_avatar_manifest", params).await).code,
            "authority_not_cut_over"
        );
        assert!(confirmer.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn avatar_manifest_one_prompt_cached_retry_and_zero_change_success() {
        let mut f = Fixture::new();
        f.cut_over();
        let a = f.create("Ada", "ada");
        let b = f.create("Grace", "grace");
        let confirmer = Arc::new(ManifestConfirm(std::sync::Mutex::new(vec![])));
        f.handler.operator_confirmer = confirmer.clone();
        let params = json!({"request_key":"avatars","replace":true,"entries":[
            {"agent_id":a,"avatar_genome":"a".repeat(32_768),"avatar_type":"creature.wild","avatar_version":1},
            {"agent_id":b,"avatar_genome":"b".repeat(32_768),"avatar_type":"creature.wild","avatar_version":1}
        ]});
        let before = f.head();
        let first =
            served_value(served(&f, DIRECT, "agent.apply_avatar_manifest", params.clone()).await);
        assert_eq!(first["applied"], 2);
        assert_eq!(f.head(), before + 2);
        let replay =
            served_value(served(&f, DIRECT, "agent.apply_avatar_manifest", params.clone()).await);
        assert_eq!(first, replay);
        assert_eq!(f.head(), before + 2);
        assert_eq!(
            confirmer.0.lock().unwrap().len(),
            1,
            "one prompt for a batch, none for retry"
        );
        let names = if a < b {
            "Ada and Grace"
        } else {
            "Grace and Ada"
        };
        assert_eq!(
            confirmer.0.lock().unwrap()[0],
            format!("Change the avatars of 2 Fonsos ({names}) to Wild version 1")
        );
        let mut single = f.params("agent.set_avatar", Some("unconfirmed-single"));
        single["agentId"] = json!(a);
        f.refusal(
            DIRECT,
            "agent.set_avatar",
            single,
            "direct_identity_write_not_admitted",
        );
        assert_eq!(
            confirmer.0.lock().unwrap().len(),
            1,
            "a batch approval cannot authorize the synchronous Direct setter"
        );
        let mut seed = params;
        seed["replace"] = json!(false);
        seed["request_key"] = json!("steady-state");
        for _ in 0..2 {
            let noop =
                served_value(served(&f, DIRECT, "agent.apply_avatar_manifest", seed.clone()).await);
            assert_eq!(noop["applied"], 0);
            assert_eq!(noop["skipped"].as_array().unwrap().len(), 2);
            assert!(noop["seq"].is_null());
            assert_eq!(
                f.head(),
                before + 2,
                "an all-skipped batch must journal nothing"
            );
            assert_eq!(
                confirmer.0.lock().unwrap().len(),
                1,
                "an all-skipped batch must not prompt"
            );
        }
    }

    #[tokio::test]
    async fn avatar_manifest_admission_and_all_validation_precede_prompt() {
        let mut f = Fixture::new();
        f.cut_over();
        let a = f.create("Ada", "ada");
        let confirmer = Arc::new(ManifestConfirm(std::sync::Mutex::new(vec![])));
        f.handler.operator_confirmer = confirmer.clone();
        let good = json!({"agent_id":a,"avatar_genome":"a".repeat(32_768),"avatar_type":"creature.wild","avatar_version":1});
        let mut invalid = good.clone();
        invalid["avatar_genome"] = json!("short");
        let mut unknown = good.clone();
        unknown["agent_id"] = json!("missing");
        let mut mixed = good.clone();
        mixed["avatar_type"] = json!("creature.classic");
        mixed["avatar_genome"] = json!("a".repeat(2048));
        let mut unknown_type = good.clone();
        unknown_type["avatar_type"] = json!("unknown.type");
        let before = f.head();
        for entries in [
            json!([]),
            json!({}),
            json!([good, invalid]),
            json!([unknown]),
            json!([good, mixed]),
            json!([good, good]),
            json!([unknown_type]),
        ] {
            let error = wire_error(
                served(
                    &f,
                    DIRECT,
                    "agent.apply_avatar_manifest",
                    json!({"entries":entries,"request_key":"bad"}),
                )
                .await,
            );
            assert!(
                matches!(
                    error.code.as_str(),
                    "invalid_request" | "invalid_avatar_manifest"
                ),
                "{error:?}"
            );
        }
        for (principal, flow, code) in [
            (
                Some(reserved(WRITER_MODULE)),
                false,
                "direct_caller_required",
            ),
            (Some(reserved("other")), false, "direct_caller_required"),
            (Some(Principal::Direct), true, "flow_scope_not_admitted"),
        ] {
            f.bind(principal, flow);
            assert_eq!(
                wire_error(
                    served(
                        &f,
                        CALLER,
                        "agent.apply_avatar_manifest",
                        json!({"entries":[good],"request_key":"denied"})
                    )
                    .await
                )
                .code,
                code
            );
        }
        assert_eq!(confirmer.0.lock().unwrap().len(), 0);
        assert_eq!(f.head(), before);
    }

    #[test]
    fn daemon_confirmation_mapping_accepts_only_confirmed() {
        assert_eq!(map_operator_confirmation(Ok(())), Ok(()));
        // PresenceUnavailable includes transport, protocol and unexpected
        // replies: the SDK exposes no separate error variants for those cases.
        for (error, expected) in [
            (SdkConfirmError::Declined, OperatorConfirmError::Declined),
            (
                SdkConfirmError::Backoff {
                    retry_after_ms: Some(4_000),
                },
                OperatorConfirmError::DeclinedRecently {
                    retry_after_ms: Some(4_000),
                },
            ),
            (
                SdkConfirmError::PresenceUnavailable,
                OperatorConfirmError::PresenceUnavailable,
            ),
            (
                SdkConfirmError::SummaryInvalid,
                OperatorConfirmError::PresenceUnavailable,
            ),
            (
                SdkConfirmError::NotPermitted,
                OperatorConfirmError::PresenceUnavailable,
            ),
            (
                SdkConfirmError::Unsupported,
                OperatorConfirmError::Unsupported,
            ),
            (
                SdkConfirmError::PresenceTimedOut,
                OperatorConfirmError::PresenceUnavailableWithReason("timeout"),
            ),
            (
                SdkConfirmError::PresenceNoKey,
                OperatorConfirmError::PresenceUnavailableWithReason("no_key"),
            ),
            (
                SdkConfirmError::PresenceNotConnected,
                OperatorConfirmError::PresenceUnavailableWithReason("not_connected"),
            ),
            (
                SdkConfirmError::PresenceWithdrawn,
                OperatorConfirmError::PresenceUnavailableWithReason("withdrawn"),
            ),
        ] {
            assert_eq!(
                map_operator_confirmation(Err(error)),
                Err(expected),
                "{error:?}"
            );
        }
        for (retry_after_ms, detail) in [
            (
                Some(4_000),
                json!({"reason":"backoff","retry_after_ms":4_000}),
            ),
            (None, json!({"reason":"backoff"})),
        ] {
            let refusal =
                HandlerError::from(OperatorConfirmError::DeclinedRecently { retry_after_ms });
            assert_eq!(refusal.code, "operator_declined");
            assert_eq!(refusal.detail, Some(detail));
        }
    }

    // Import sources are built with core's own migrations, copied byte for byte,
    // so the handler reads the schema a real core store has. The bad-row cases
    // here keep every foreign-key reference valid (see the fixture builder below).
    // Source: prefrontal 873870be8 crates/prefrontal-core-store/migrations/
    // 076_agent_registry.sql, 080_agent_github_identity.sql, 082_wake_delivery.sql,
    // 109_agent_generation.sql, 112_agent_avatar.sql, 126_agent_labels.sql.
    const MIGRATIONS: &[&str] = &[
        include_str!("../../entorhinal-core/tests/fixtures/core-agent-migrations/076_agent_registry.sql"),
        include_str!("../../entorhinal-core/tests/fixtures/core-agent-migrations/080_agent_github_identity.sql"),
        include_str!("../../entorhinal-core/tests/fixtures/core-agent-migrations/082_wake_delivery.sql"),
        include_str!("../../entorhinal-core/tests/fixtures/core-agent-migrations/109_agent_generation.sql"),
        include_str!("../../entorhinal-core/tests/fixtures/core-agent-migrations/112_agent_avatar.sql"),
        include_str!("../../entorhinal-core/tests/fixtures/core-agent-migrations/126_agent_labels.sql"),
    ];

    struct Fixture {
        root: PathBuf,
        source: Option<RegistryStore>,
        descriptor: StorageDescriptor,
        handler: ProjectsHandler,
    }

    impl Fixture {
        fn new() -> Self {
            let fixture_id = format!(
                "{}-{}",
                std::process::id(),
                COUNTER.fetch_add(1, Ordering::Relaxed)
            );
            let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("../../target/module-agent-fixtures")
                .join(&fixture_id);
            std::fs::create_dir_all(&root).unwrap();
            let descriptor = |name: &str| StorageDescriptor {
                module_id: "entorhinal".into(),
                storage_namespace: format!("{fixture_id}-{name}"),
                isolation: Isolation::Module,
                backend: StorageBackend::Sqlite {
                    path: root.join(name).to_string_lossy().into_owned(),
                },
            };
            // Build the source through `RegistryStore`'s public API rather than
            // adding a SQLite dependency to this crate. That API keeps foreign keys
            // on, which is fine here: these tests prove the request path, and the
            // broken-reference cases live in entorhinal-core's agent_import tests,
            // which build sources with foreign keys off.
            let source = RegistryStore::open(&descriptor("snapshot.db")).unwrap();
            source.apply_entry("fixture", "{}", "fixture", None, |tx| {
                tx.execute_batch("PRAGMA defer_foreign_keys=ON; DROP TABLE agent_name_claim; DROP TABLE agent;")?;
                for migration in MIGRATIONS { tx.execute_batch(migration)?; }
                Ok(())
            }).unwrap();
            let descriptor = descriptor("store.db");
            let handler = ProjectsHandler::with_runtime(INCARNATION.into(), || NOW)
                .with_operator_confirmer(Arc::new(Yes));
            *handler.store.lock().unwrap() = Some(RegistryStore::open(&descriptor).unwrap());
            handler.route_admissions().insert(
                OPERATOR,
                RouteAdmission::from_bind(Some(reserved(WRITER_MODULE)), None),
            );
            handler.route_admissions().insert(
                DIRECT,
                RouteAdmission::from_bind(Some(Principal::Direct), None),
            );
            Self {
                root,
                source: Some(source),
                descriptor,
                handler,
            }
        }

        fn source_sql(&self, sql: &str) {
            self.source
                .as_ref()
                .unwrap()
                .apply_entry("fixture", "{}", "fixture", None, |tx| tx.execute_batch(sql))
                .unwrap();
        }

        fn bind(&self, principal: Option<Principal>, flow: bool) {
            self.handler.route_admissions().remove(&CALLER);
            if principal.is_some() || flow {
                self.handler.route_admissions().insert(
                    CALLER,
                    RouteAdmission::from_bind(
                        principal,
                        flow.then(|| flow_stamp(Some("fl_test"))).as_ref(),
                    ),
                );
            }
        }

        fn head(&self) -> i64 {
            self.handler.with_store(|store| store.generation()).unwrap()
        }

        fn outcome(&self, route: RouteKey, method: &str, params: Value) -> HandlerOutcome {
            if route == DIRECT
                && matches!(
                    method,
                    "agent.repair_workspaces" | "agent.apply_avatar_manifest" | DISPOSE_MANY
                )
            {
                return tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(self.handler.handle_served_request(
                        &serde_json::to_vec(&json!({"method":method,"params":params})).unwrap(),
                        route,
                    ));
            }
            self.handler.handle_request(
                &serde_json::to_vec(&json!({"method":method,"params":params})).unwrap(),
                route,
            )
        }

        fn success(&self, method: &str, params: Value) -> Value {
            let body = match self.outcome(
                if matches!(
                    method,
                    "agent.repair_workspaces" | "agent.apply_avatar_manifest" | DISPOSE_MANY
                ) {
                    DIRECT
                } else {
                    OPERATOR
                },
                method,
                params,
            ) {
                HandlerOutcome::Response(body) => body,
                HandlerOutcome::Error { code, message } => panic!("{method}: {code}: {message}"),
                HandlerOutcome::ErrorWithDetail {
                    code,
                    message,
                    detail,
                } => panic!("{method}: {code}: {message}: {detail}"),
                HandlerOutcome::Streamed => panic!("mutations must not stream"),
            };
            let value: Value = serde_json::from_slice(&body).unwrap();
            let result = value["result"].clone();
            assert_eq!(result["incarnation"], self.handler.incarnation);
            assert!(result["generation"].is_i64());
            assert!(result.get("noop").is_none());
            result
        }

        fn refusal(&self, route: RouteKey, method: &str, params: Value, code: &str) -> ErrorBody {
            let head = self.head();
            let error = wire_error(self.outcome(route, method, params));
            assert_eq!(error.code, code, "{method}: {}", error.message);
            assert_eq!(self.head(), head, "{method} refusal must append nothing");
            error
        }

        fn params(&self, method: &str, key: Option<&str>) -> Value {
            // Field names and casing are core's request bodies for the same op.
            // Entorhinal's differences: a required `request_key`, an optional
            // `actor`, and no caller or residence fields (core strips those).
            // Source: prefrontal 873870be8 crates/prefrontal-core-module/src/agent_registry_ops.rs:548-732.
            let mut value = match method {
                "agent.repair_workspaces" => json!({}),
                "agent.apply_avatar_manifest" => {
                    json!({"entries":[{"agent_id":A,"avatar_genome":"b".repeat(32_768),"avatar_type":"creature.wild","avatar_version":1}]})
                }
                "agent.create" => json!({"role":"assistant","name":"Alice","tag":"test"}),
                "agent.rename" => json!({"agent_id":A,"name":"Renamed"}),
                "agent.update_tag" => json!({"agent_id":A,"tag":"changed"}),
                "agent.set_labels" => json!({"agent_id":A,"labels":["One","Two"]}),
                "agent.set_avatar" => {
                    json!({"agentId":A,"genome":"a".repeat(2048),"type":"creature.classic","version":2,"seedOnly":false})
                }
                "agent.set_github_identity" => json!({"agent_id":A,"github_identity":null}),
                "agent.set_supervisor" => json!({"agent_id":A,"supervisor_agent_id":null}),
                "agent.dispose" => json!({"agent_id":A}),
                DISPOSE_MANY => json!({"agent_ids":[A]}),
                "agent.merge" => json!({"agent_id":A,"into_agent_id":"agent_0000000000000002"}),
                "agent.import" => json!({"snapshot_path":self.root.join("snapshot.db")}),
                _ => panic!("not a mutation: {method}"),
            };
            if let Some(key) = key {
                value["request_key"] = json!(key);
            }
            value
        }

        fn cut_over(&self) -> Value {
            self.success(
                "agent.import",
                self.params("agent.import", Some("committed-agent.import")),
            )
        }

        fn create(&self, name: &str, key: &str) -> String {
            let mut params = self.params("agent.create", Some(key));
            params["name"] = json!(name);
            self.success("agent.create", params)["agent"]["agent_id"]
                .as_str()
                .unwrap()
                .into()
        }

        fn restart(&mut self) {
            let previous = self.handler.store.lock().unwrap().take();
            drop(previous);
            self.handler = ProjectsHandler::with_runtime("fedcba9876543210".into(), || NOW + 1)
                .with_operator_confirmer(Arc::new(Yes));
            *self.handler.store.lock().unwrap() =
                Some(RegistryStore::open(&self.descriptor).unwrap());
            self.handler.route_admissions().insert(
                OPERATOR,
                RouteAdmission::from_bind(Some(reserved(WRITER_MODULE)), None),
            );
            self.handler.route_admissions().insert(
                DIRECT,
                RouteAdmission::from_bind(Some(Principal::Direct), None),
            );
        }

        fn register(&self) {
            self.handler
                .with_store(|store| {
                    store.register(RegisterRequest {
                        project_id: Some("pj-project".into()),
                        workspace_id: Some("workspace".into()),
                        name: "Project".into(),
                        ..Default::default()
                    })
                })
                .unwrap();
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            self.handler.store.lock().unwrap().take();
            self.source.take();
            std::fs::remove_dir_all(&self.root).unwrap();
        }
    }

    // Turn a handler outcome into the error body the SDK sends on the wire, the
    // same conversion its serve loop does, then decode that body independently.
    // A refusal's structured fields must arrive in `detail`; a test that only
    // inspected the in-process error could pass while the wire carried prose.
    // Source: subc-client-rs 0.26.1 src/lib.rs, ErrorWithDetail serve arm.
    fn wire_error(outcome: HandlerOutcome) -> ErrorBody {
        let body = match outcome {
            HandlerOutcome::Error { code, message } => ErrorBody::new(code, message),
            HandlerOutcome::ErrorWithDetail {
                code,
                message,
                detail,
            } => ErrorBody::new(code, message).with_detail(detail),
            _ => panic!("expected a refusal, never a cached success"),
        };
        let bytes = serde_json::to_vec(&body).unwrap();
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Decoder {
            code: String,
            message: String,
            detail: Option<Value>,
        }
        let decoded: Decoder = serde_json::from_slice(&bytes).unwrap();
        ErrorBody {
            code: decoded.code,
            message: decoded.message,
            detail: decoded.detail,
        }
    }

    macro_rules! create_role_detail_test {
        ($name:ident, $params:expr, $message:expr, $detail:expr) => {
            #[test]
            fn $name() {
                let f = Fixture::new();
                f.cut_over();
                let error = f.refusal(OPERATOR, "agent.create", $params, "invalid_role_shape");
                assert_eq!(error.message, $message);
                assert_eq!(error.detail, Some($detail));
            }
        };
    }

    create_role_detail_test!(
        create_role_detail_shape,
        json!({"role":"head","workspace_id":"W","name":"Alice","tag":"test","request_key":"shape"}),
        "role does not match project_id and workspace_id",
        json!({"role":"head","project_id":false,"workspace_id":true,"reason":"shape"})
    );
    create_role_detail_test!(
        create_role_detail_invalid_project_id,
        json!({"role":"hiree","project_id":" ","workspace_id":"W","name":"Alice","tag":"test","request_key":"project"}),
        "invalid project_id",
        json!({"role":"hiree","project_id":true,"workspace_id":true,"reason":"invalid_project_id"})
    );
    create_role_detail_test!(
        create_role_detail_invalid_workspace_id,
        json!({"role":"workspace_head","workspace_id":"","name":"Alice","tag":"test","request_key":"workspace"}),
        "invalid workspace_id",
        json!({"role":"workspace_head","project_id":false,"workspace_id":true,"reason":"invalid_workspace_id"})
    );

    #[test]
    fn create_role_detail_served_vectors() {
        let f = Fixture::new();
        f.cut_over();
        let mut records = Vec::new();
        for (case, params) in [
            (
                "shape",
                json!({"role":"head","workspace_id":"W","name":"Alice","tag":"test","request_key":"shape"}),
            ),
            (
                "invalid_project_id",
                json!({"role":"hiree","project_id":" ","workspace_id":"W","name":"Alice","tag":"test","request_key":"project"}),
            ),
            (
                "invalid_workspace_id",
                json!({"role":"workspace_head","workspace_id":"","name":"Alice","tag":"test","request_key":"workspace"}),
            ),
        ] {
            let request = json!({"method":"agent.create","params":params});
            let error = wire_error(f.outcome(OPERATOR, "agent.create", params));
            assert_eq!(error.code, "invalid_role_shape");
            records.push(format!(
                "  {}",
                json!({"case":case,"request_bytes":serde_json::to_string(&request).unwrap(),"outcome":"error","reply_bytes":serde_json::to_string(&error).unwrap()})
            ));
        }
        crate::served_vectors::published_file(
            "catalog-hire-v1",
            "create-role-shape-refusals.json",
            records,
        );
    }

    fn principals() -> Vec<Option<Principal>> {
        vec![
            Some(reserved(WRITER_MODULE)),
            Some(Principal::Direct),
            Some(reserved("claustrum")),
            Some(reserved("callosum")),
            Some(reserved("aft")),
            Some(Principal::Unverified),
            None,
        ]
    }

    #[tokio::test]
    async fn import_and_rebuild_never_invent_an_avatar() {
        fn no_entropy() -> Result<entorhinal_core::agent::StoredAgentAvatar, HandlerError> {
            panic!("imports must not draw an avatar")
        }
        let mut f = Fixture::new();
        f.handler.agent_avatar_draw = no_entropy;
        f.source_sql("INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms) VALUES('agent_0000000000000001','Imported','','assistant',10,10); INSERT INTO agent_name_claim(agent_id,namespace_kind,namespace_key,normalized_name,display_name,claimed_at_ms) VALUES('agent_0000000000000001','assistant','global','imported','Imported',10);");
        let body = serde_json::to_vec(&json!({"method":"agent.import","params":f.params("agent.import",Some("import-without-avatar"))})).unwrap();
        let outcome = f.handler.handle_served_request(&body, OPERATOR).await;
        assert!(
            matches!(outcome, HandlerOutcome::Response(_)),
            "{outcome:?}"
        );
        f.handler
            .with_store(|store| {
                assert!(store.agent_row(A).unwrap().unwrap().avatar.is_none());
                store.rebuild()?;
                assert!(store.agent_row(A).unwrap().unwrap().avatar.is_none());
                Ok(())
            })
            .unwrap();
    }

    /// Commit a real key for every op; later admission tests must not read those
    /// cache entries, even when their bodies would otherwise decode or succeed.
    fn commit_every_mutation(f: &Fixture) -> Vec<(&'static str, Value, Value)> {
        f.register();
        f.source_sql("INSERT INTO agent(agent_id,name,tag,role,project_id,workspace_id,created_at_ms,updated_at_ms) VALUES('agent_0000000000000003','Stale head','','head','pj-project','workspace',10,10); INSERT INTO agent_name_claim(agent_id,namespace_kind,namespace_key,normalized_name,display_name,claimed_at_ms) VALUES('agent_0000000000000003','workspace','workspace','stale head','Stale head',10);");
        let import = f.cut_over();
        assert_eq!(import["agents_imported"], 1);
        assert_eq!(import["claims_imported"], 1);
        let mut committed = vec![(
            "agent.import",
            f.params("agent.import", Some("committed-agent.import")),
            import,
        )];
        let params = f.params(
            "agent.repair_workspaces",
            Some("committed-agent.repair_workspaces"),
        );
        let repaired = f.success("agent.repair_workspaces", params.clone());
        assert_eq!(repaired["cleared"], 1);
        committed.push(("agent.repair_workspaces", params, repaired));
        let mut create = f.params("agent.create", Some("committed-agent.create"));
        create["actor"] = json!("operator:test");
        let created = f.success("agent.create", create.clone());
        let id = created["agent"]["agent_id"].as_str().unwrap();
        committed.push(("agent.create", create, created.clone()));
        let mut manifest = f.params(
            "agent.apply_avatar_manifest",
            Some("committed-agent.apply_avatar_manifest"),
        );
        manifest["entries"][0]["agent_id"] = json!(id);
        let applied = f.success("agent.apply_avatar_manifest", manifest.clone());
        committed.push(("agent.apply_avatar_manifest", manifest, applied));
        for method in [
            "agent.rename",
            "agent.update_tag",
            "agent.set_labels",
            "agent.set_avatar",
            "agent.set_github_identity",
            "agent.dispose",
        ] {
            let mut params = f.params(method, Some(&format!("committed-{method}")));
            params[if method == "agent.set_avatar" {
                "agentId"
            } else {
                "agent_id"
            }] = json!(id);
            let result = f.success(method, params.clone());
            committed.push((method, params, result));
        }
        let source = f.create("Merge source", "merge-source");
        let target = f.create("Merge target", "merge-target");
        let params =
            json!({"agent_id":source,"into_agent_id":target,"request_key":"committed-agent.merge"});
        let result = f.success("agent.merge", params.clone());
        committed.push(("agent.merge", params, result));
        let retire = f.create("Batch retire target", "batch-retire-target");
        let params = json!({"agent_ids":[retire],"request_key":"committed-agent.dispose_many"});
        let result = f.success(DISPOSE_MANY, params.clone());
        committed.push((DISPOSE_MANY, params, result));
        assert_eq!(committed.len(), 12);
        committed
    }

    #[test]
    fn every_agent_mutation_is_flow_refused_for_every_principal_before_and_after_cutover() {
        let f = Fixture::new();
        let mut committed = Vec::new();
        for after in [false, true] {
            if after {
                committed = commit_every_mutation(&f);
            }
            for principal in principals() {
                f.bind(principal.clone(), true);
                for method in MUTATING_METHODS {
                    assert!(
                        crate::MUTATING_METHODS.contains(method),
                        "{method} must be flow checked"
                    );
                    let cached = committed
                        .iter()
                        .find(|(op, _, _)| op == method)
                        .map(|(_, params, _)| params.clone())
                        .unwrap_or_else(|| f.params(method, Some(&format!("committed-{method}"))));
                    for params in [
                        Value::Null,
                        f.params(method, None),
                        f.params(method, Some("fresh-flow")),
                        cached,
                    ] {
                        let error = f.refusal(CALLER, method, params, "flow_scope_not_admitted");
                        assert!(
                            error.detail.is_none(),
                            "{method} from {principal:?}, after={after}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn agent_principal_matrix_precedes_decode_keys_and_cached_replies_before_and_after_cutover() {
        let f = Fixture::new();
        for method in MUTATING_METHODS {
            if !matches!(
                *method,
                "agent.import"
                    | "agent.repair_workspaces"
                    | "agent.apply_avatar_manifest"
                    | DISPOSE_MANY
            ) {
                f.refusal(
                    OPERATOR,
                    method,
                    f.params(method, Some("before")),
                    "authority_not_cut_over",
                );
            }
        }
        let mut committed = Vec::new();
        for after in [false, true] {
            if after {
                committed = commit_every_mutation(&f);
            }
            for principal in principals() {
                f.bind(principal.clone(), false);
                for method in MUTATING_METHODS {
                    if (principal == Some(reserved(WRITER_MODULE))
                        && !matches!(
                            *method,
                            "agent.repair_workspaces"
                                | "agent.apply_avatar_manifest"
                                | DISPOSE_MANY
                        ))
                        || (*method == SET_GITHUB_IDENTITY
                            && principal == Some(reserved("claustrum")))
                    {
                        assert!(f.handler.admit(method, CALLER).is_ok());
                        continue;
                    }
                    let code = if matches!(
                        *method,
                        "agent.repair_workspaces" | "agent.apply_avatar_manifest" | DISPOSE_MANY
                    ) && principal != Some(Principal::Direct)
                    {
                        "direct_caller_required"
                    } else if principal == Some(Principal::Direct) {
                        "direct_identity_write_not_admitted"
                    } else {
                        "write_not_permitted"
                    };
                    if *method == "agent.import" {
                        let mut missing = f.params(method, Some("missing-snapshot"));
                        missing["snapshot_path"] = json!(f.root.join("missing.db"));
                        f.refusal(CALLER, method, missing, code);
                    }
                    let cached = committed
                        .iter()
                        .find(|(op, _, _)| op == method)
                        .map(|(_, params, _)| params.clone())
                        .unwrap_or_else(|| f.params(method, Some(&format!("committed-{method}"))));
                    for params in [
                        Value::Null,
                        f.params(method, None),
                        f.params(method, Some("fresh-principal")),
                        cached,
                    ] {
                        let error = f.refusal(CALLER, method, params, code);
                        assert!(error.detail.is_none());
                        assert!(error.message.contains(method));
                        if principal == Some(Principal::Direct) {
                            assert!(error.message.contains("prefrontal's relay"));
                        }
                    }
                }
            }
        }
        for (method, params, result) in committed {
            let head = f.head();
            assert_eq!(f.success(method, params), result);
            assert_eq!(f.head(), head, "operator retry of {method} is cached");
        }
    }

    #[test]
    fn strict_agent_bodies_and_request_keys_precede_cutover_and_cache() {
        let f = Fixture::new();
        for after in [false, true] {
            if after {
                f.cut_over();
            }
            for method in MUTATING_METHODS {
                let route = if matches!(
                    *method,
                    "agent.repair_workspaces" | "agent.apply_avatar_manifest" | DISPOSE_MANY
                ) {
                    DIRECT
                } else {
                    OPERATOR
                };
                for body in [Value::Null, json!([]), json!("bad"), json!({})] {
                    let code = if *method == "agent.repair_workspaces" && body == json!({}) {
                        "request_key_required"
                    } else {
                        "invalid_request"
                    };
                    f.refusal(route, method, body, code);
                }
                for key in [None, Some("")] {
                    f.refusal(route, method, f.params(method, key), "request_key_required");
                }
                let mut body = f.params(method, None);
                body["request_key"] = Value::Null;
                f.refusal(route, method, body, "request_key_required");
                for field in ["request_key", "actor"] {
                    let mut body = f.params(method, Some("key"));
                    body[field] = json!(42);
                    f.refusal(route, method, body, "invalid_request");
                }
                for field in [
                    "callerHarness",
                    "callerSession",
                    "harness",
                    "session_id",
                    "session",
                    "caller_directory",
                    "caller_session",
                    "persona_ref",
                    "residence",
                    "wake_policy",
                    "wake_policy_version",
                    "sleep",
                    "bounced_deliveries",
                    "residence_machine_id",
                    "origin",
                    "unknown",
                ] {
                    let mut body = f.params(method, Some("key"));
                    body[field] = Value::Null;
                    f.refusal(route, method, body, "invalid_request");
                }
            }
        }
        let params = f.params("agent.create", Some("create-retry"));
        let created = f.success("agent.create", params.clone());
        let mut removed = params;
        removed["persona_ref"] = json!("not restored by a retry");
        f.refusal(OPERATOR, "agent.create", removed, "invalid_request");
        assert_eq!(created["agent"]["created_at"], NOW);

        for body in [b"not json".as_slice(), b"{}", b"{\"method\":42}"] {
            let head = f.head();
            let error = wire_error(f.handler.handle_request(body, OPERATOR));
            assert_eq!(error.code, "invalid_request");
            assert_eq!(f.head(), head);
        }
    }

    #[test]
    fn mutation_fields_pin_core_casing_labels_targets_and_all_four_create_roles() {
        let f = Fixture::new();
        f.register();
        f.cut_over();
        for (role, project, workspace) in [
            ("assistant", None, None),
            ("workspace_head", None, Some("workspace")),
            ("head", Some("pj-project"), None),
            ("hiree", Some("pj-project"), None),
        ] {
            let body = json!({"role":role,"name":role,"tag":"test","project_id":project,"workspace_id":workspace,"actor":null,"supervisor_agent_id":null,"request_key":role});
            let reply = f.success("agent.create", body);
            assert_eq!(reply["agent"]["role"], role);
            assert_eq!(reply["agent"]["name_version"], 1);
        }
        let id = f.create("Labels", "labels-target");
        // Core's set_labels names its target as either `agent` or `agent_id`, and
        // exactly one of them must be present and non-empty.
        // Source: prefrontal 873870be8 crates/prefrontal-core-module/src/agent_registry_ops.rs:609-628.
        for target in ["agent", "agent_id"] {
            let body = json!({target:id,"labels":["One"],"request_key":target});
            assert_eq!(f.success("agent.set_labels", body)["agent"]["agent_id"], id);
        }
        for body in [
            json!({"agent":id,"agent_id":id}),
            json!({}),
            json!({"agent":""}),
            json!({"agent_id":""}),
        ] {
            let mut body = body;
            body["labels"] = json!([]);
            body["request_key"] = json!("bad-labels");
            f.refusal(OPERATOR, "agent.set_labels", body, "invalid_request");
        }
        // Core's set_avatar body is camelCase (`agentId`, `seedOnly`, `type`); the
        // snake_case spellings are refused as unknown fields, as core refuses them.
        // Source: prefrontal 873870be8 crates/prefrontal-core-module/src/agent_registry_ops.rs:631-646.
        for (field, alias) in [
            ("agentId", "agent_id"),
            ("seedOnly", "seed_only"),
            ("type", "avatar_type"),
        ] {
            let mut body = f.params("agent.set_avatar", Some("bad-avatar"));
            let value = body.as_object_mut().unwrap().remove(field).unwrap();
            body[alias] = value;
            f.refusal(OPERATOR, "agent.set_avatar", body, "invalid_request");
        }
        for (method, field, value) in [
            ("agent.create", "role", json!("hire")),
            ("agent.create", "projectId", json!("pj-project")),
            (
                "agent.set_github_identity",
                "github_identity",
                json!({"kind":"unknown"}),
            ),
        ] {
            let mut body = f.params(method, Some("bad-shape"));
            body[field] = value;
            f.refusal(OPERATOR, method, body, "invalid_request");
        }
    }

    #[test]
    fn import_and_mutation_retries_keep_commit_generation_but_use_restart_incarnation() {
        let mut f = Fixture::new();
        let committed = commit_every_mutation(&f);
        let head = f.head();
        f.restart();
        for (method, mut params, mut expected) in committed {
            // Changed valid bodies still return the original commit, including
            // an import whose snapshot path no longer points to an existing file.
            if method == "agent.import" {
                params["snapshot_path"] = json!(f.root.join("missing.db"));
            }
            if method == "agent.create" {
                params["name"] = json!("Changed retry");
            }
            expected["incarnation"] = json!("fedcba9876543210");
            assert_eq!(f.success(method, params), expected);
            assert_eq!(f.head(), head);
        }
        let mut params = f.params("agent.import", Some("fresh-import"));
        params["snapshot_path"] = json!(f.root.join("missing.db"));
        f.refusal(OPERATOR, "agent.import", params, "import_already_done");
        f.refusal(
            OPERATOR,
            "agent.import",
            json!({"request_key":"committed-agent.import"}),
            "invalid_request",
        );
        let mut params = f.params("agent.rename", Some("committed-agent.create"));
        params["agent_id"] = json!("missing");
        f.refusal(
            OPERATOR,
            "agent.rename",
            params,
            "request_key_reused_across_ops",
        );
    }

    #[test]
    fn structured_refusals_use_error_with_detail_and_wire_decoder() {
        let f = Fixture::new();
        f.register();
        f.source_sql("INSERT INTO agent(agent_id,name,tag,role,project_id,created_at_ms,updated_at_ms) VALUES('agent_0000000000000001','Imported','test','head','pj-project',1,2);
            INSERT INTO agent_name_claim(agent_id,namespace_kind,namespace_key,normalized_name,display_name,claimed_at_ms) VALUES('agent_0000000000000001','workspace','workspace','imported','Imported',1);");
        f.cut_over();
        let mut params = f.params("agent.create", Some("taken"));
        params["role"] = json!("head");
        params["project_id"] = json!("pj-project");
        let error = f.refusal(OPERATOR, "agent.create", params, "agent_project_taken");
        assert_eq!(error.detail, Some(json!({"agent_id":A,"request_key":null})));
        f.success("agent.dispose", f.params("agent.dispose", Some("dispose")));
        let error = f.refusal(
            OPERATOR,
            "agent.rename",
            f.params("agent.rename", Some("gone")),
            "gone",
        );
        // Replies about a retired agent use core's `gone` object, reason `deleted`
        // with the time in milliseconds, so existing clients decode it unchanged.
        // The stored row and the change feed call the same state `retired`.
        // Source: prefrontal 873870be8 crates/prefrontal-core-module/src/agent_registry_ops.rs:992-1001.
        assert_eq!(error.detail, Some(json!({"reason":"deleted","at":NOW})));
        let mut head = f.params("agent.create", Some("head-create"));
        head["role"] = json!("head");
        head["project_id"] = json!("pj-project");
        let created = f.success("agent.create", head.clone());
        head["name"] = json!("Another head");
        head["request_key"] = json!("head-duplicate");
        let error = f.refusal(OPERATOR, "agent.create", head, "agent_project_taken");
        assert_eq!(
            error.detail,
            Some(json!({"agent_id":created["agent"]["agent_id"],"request_key":"head-create"}))
        );
        let target = f.create("Target", "target");
        let source = f.create("Source", "source");
        f.success(
            "agent.merge",
            json!({"agent_id":source,"into_agent_id":target,"request_key":"merge"}),
        );
        let error = f.refusal(
            OPERATOR,
            "agent.update_tag",
            json!({"agent_id":source,"tag":"new","request_key":"merged-gone"}),
            "gone",
        );
        assert_eq!(
            error.detail,
            Some(json!({"reason":"merged","at":NOW,"into_agent_id":target}))
        );

        let bad = Fixture::new();
        bad.source_sql("INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms,terminal_reason,terminal_at_ms) VALUES('INVALID','Bad','test','assistant',1,2,'deleted',3);");
        let error = bad.refusal(
            OPERATOR,
            "agent.import",
            bad.params("agent.import", Some("bad-import")),
            "import_invariant_failed",
        );
        assert_eq!(
            error.detail,
            Some(json!({"check":"agent_id","agent_id":"INVALID"}))
        );
        bad.refusal(
            OPERATOR,
            "agent.rename",
            bad.params("agent.rename", Some("no-marker")),
            "authority_not_cut_over",
        );
    }

    #[test]
    fn project_mutations_keep_their_gate_before_and_after_cutover_including_rebuild() {
        let f = Fixture::new();
        for after in [false, true] {
            if after {
                f.cut_over();
            }
            for principal in principals() {
                f.bind(principal.clone(), false);
                for method in crate::MUTATING_METHODS
                    .iter()
                    // Operator-only log changes have their own confirmation tests.
                    // Self-admitted methods have their own rule, covered in sessions.rs.
                    // User-profile writes have narrower admission and dedicated tests.
                    .filter(|method| {
                        !MUTATING_METHODS.contains(method)
                            && **method != "identity_log.enable"
                            && **method != crate::user_profile::SET
                            && !crate::SELF_ADMITTED_METHODS.contains(method)
                    })
                {
                    if *method == crate::catalog_hire::METHOD {
                        if principal == Some(reserved(WRITER_MODULE)) {
                            assert!(f.handler.admit(method, CALLER).is_ok());
                        } else {
                            f.refusal(CALLER, method, Value::Null, "caller_forbidden");
                        }
                        continue;
                    }
                    if *method == crate::record_creation::WORKSPACE {
                        f.refusal(CALLER, method, Value::Null, "write_not_permitted");
                        continue;
                    }
                    let confirmed_folder_write = matches!(
                        *method,
                        "approve_root"
                            | "approve_root_confirmed"
                            | "approve_project"
                            | "approve_projects"
                            | "register"
                            | crate::register_many::METHOD
                            | crate::relocate_root::METHOD
                            | "attach_root"
                            | "add_root"
                            | crate::workspace_approval::APPROVE
                            | crate::workspace_approval::APPROVE_CONFIRMED
                    );
                    let folder_job_write =
                        matches!(*method, "project.folder_add" | "project.folder_cancel");
                    let registration_remove = crate::project_remove::write(method);
                    // Direct must use the served operator prompt for these writes.
                    // The prefrontal module cannot make these writes unconfirmed.
                    let operator_confirmed = confirmed_folder_write
                        || folder_job_write
                        || registration_remove
                        || crate::project_pack::CONFIRMED.contains(method);
                    let direct_only = operator_confirmed
                        || matches!(
                            *method,
                            "unapprove_root"
                                | "unapprove_project"
                                | "set_workspace_root"
                                | crate::workspace_approval::UNAPPROVE
                        )
                        || *method == crate::store_origin::ADOPT
                        || *method == crate::restore_ops::TAKE_ALL
                        || *method == "placement.backfill"
                        || *method == "move_root_to_new_project"
                        || crate::hub_move::WRITES.contains(method)
                        || crate::hub_join::WRITES.contains(method)
                        || crate::hub_reconcile::WRITES.contains(method)
                        || *method == crate::project_pack::SEED
                        || crate::themes::METHODS.contains(method)
                        || crate::catalog_ops::WRITES
                            .iter()
                            .chain(std::iter::once(&crate::catalog_publish::PUBLISH))
                            .chain(std::iter::once(&crate::catalog_publish::PUBLISH_RELEASE))
                            .chain(crate::catalog_publish::STATUS_WRITES)
                            .chain(std::iter::once(&crate::catalog_seed::SEED))
                            .any(|candidate| candidate == method);
                    if operator_confirmed && principal == Some(Principal::Direct) {
                        f.refusal(CALLER, method, Value::Null, "operator_presence_unavailable");
                    } else if principal == Some(Principal::Direct)
                        || (crate::hub_move::WRITES.contains(method)
                            && principal == Some(reserved("callosum")))
                        || (!direct_only && principal == Some(reserved(WRITER_MODULE)))
                    {
                        assert!(
                            f.handler.admit(method, CALLER).is_ok(),
                            "{method} should be admitted from {principal:?}"
                        );
                    } else {
                        f.refusal(
                            CALLER,
                            method,
                            Value::Null,
                            if folder_job_write
                                || registration_remove
                                || crate::themes::METHODS.contains(method)
                            {
                                "caller_forbidden"
                            } else {
                                "write_not_permitted"
                            },
                        );
                    }
                }
                if principal == Some(Principal::Direct)
                    || principal == Some(reserved(WRITER_MODULE))
                {
                    assert!(matches!(
                        f.outcome(CALLER, "rebuild", json!({})),
                        HandlerOutcome::Response(_)
                    ));
                }
            }
        }
    }

    #[test]
    fn deferred_and_removed_methods_are_unknown_for_every_route_and_write_nothing() {
        let f = Fixture::new();
        for after in [false, true] {
            if after {
                f.cut_over();
            }
            for principal in principals() {
                for flow in [false, true] {
                    f.bind(principal.clone(), flow);
                    for method in [
                        "create_project",
                        "workspace.document",
                        "workspace.set_document",
                        "create_head",
                        "create_hire",
                        "dispose_agent",
                        "grants.list",
                        "grants.revoke",
                        "grants.would_ask",
                        "grants.offer",
                        "grants.anything",
                        "agent.fleet_overview",
                        "agent.set_sleep",
                        "agent.update_wake_policy",
                    ] {
                        f.refusal(
                            CALLER,
                            method,
                            json!({"request_key":"unused"}),
                            "unknown_method",
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn incarnation_is_a_fresh_lowercase_sixteen_hex_nonce() {
        let a = crate::incarnation::new_incarnation().unwrap();
        let b = crate::incarnation::new_incarnation().unwrap();
        for value in [&a, &b] {
            assert_eq!(value.len(), 16);
            assert!(value
                .bytes()
                .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c)));
        }
        assert_ne!(a, b);
    }

    #[test]
    fn agent_writes_record_attested_principal_and_optional_actor() {
        let f = Fixture::new();
        f.cut_over();
        for (key, actor) in [
            ("absent", None),
            ("null", Some(Value::Null)),
            ("present", Some(json!("operator:test"))),
        ] {
            let mut params = f.params("agent.create", Some(key));
            params["name"] = json!(key);
            if let Some(actor) = actor {
                params["actor"] = actor;
            }
            f.success("agent.create", params);
        }
        // A fixture-only journal probe exposes the stored columns; it is not a
        // second production write path or a synthetic handler reply.
        let (_, rows) = f.handler.with_store(|store| store.apply_entry("fixture-probe", "{}", "fixture", None, |tx| {
            let mut statement = tx.prepare("SELECT op,principal,actor,created_at FROM registry_journal WHERE op LIKE 'agent.%' ORDER BY seq")?;
            let rows = statement.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?, row.get::<_, i64>(3)?)))?;
            rows.collect::<Result<Vec<_>, _>>()
        })).unwrap();
        assert_eq!(
            rows,
            vec![
                (
                    "agent.cutover".into(),
                    "reserved:prefrontal".into(),
                    "module".into(),
                    NOW
                ),
                (
                    "agent.create".into(),
                    "reserved:prefrontal".into(),
                    "module".into(),
                    NOW
                ),
                (
                    "agent.create".into(),
                    "reserved:prefrontal".into(),
                    "module".into(),
                    NOW
                ),
                (
                    "agent.create".into(),
                    "reserved:prefrontal".into(),
                    "operator:test".into(),
                    NOW
                ),
            ]
        );
    }
}
