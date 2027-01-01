//! Machine-local move queries and operator controls. These operations never
//! join the shared journal writer or contact a participant from the handler.

use super::agent_ops::{ConfirmationGuard, OperatorConfirmError};
use super::shared_write::OPERATOR_BOUND;
use super::{encode_result, hub_moves, HandlerError, ProjectsHandler, RouteKey};
use cortexkit_role_agent_data::refs::CutId;
use entorhinal_core::{
    move_record::MoveParticipant,
    move_store::MoveSetting,
    session_carry::{PACKAGE_CLOSURE_KIND, SESSION_BINDINGS_KIND},
    RegistryStore,
};
use serde::Deserialize;
use serde_json::{json, Value};
use subc_protocol::Principal;
use tokio::time::{timeout_at, Instant};

pub(super) const STATUS: &str = "agent.move_status";
pub(super) const REFS: &str = "agent.move_refs";
pub(super) const MOVES: &str = "agent.moves";
pub(super) const ABORT: &str = "agent.move_abort";
pub(super) const SET_LID: &str = "agent.set_lid_close_moves";
pub(super) const READS: &[&str] = &[STATUS, REFS, MOVES];
pub(super) const WRITES: &[&str] = &[ABORT, SET_LID];

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StatusRequest {
    cut_id: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RefsRequest {
    #[serde(rename = "cutId")]
    cut_id: CutId,
}
#[derive(Deserialize)]
struct RefsPlan {
    participants: Vec<MoveParticipant>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AbortRequest {
    cut_id: String,
    request_key: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SettingRequest {
    enabled: bool,
    request_key: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EmptyRequest {}

fn parse<T: serde::de::DeserializeOwned>(params: Value) -> Result<T, HandlerError> {
    serde_json::from_value(params).map_err(|e| HandlerError::new("invalid_request", e.to_string()))
}
fn require_key(key: &str) -> Result<(), HandlerError> {
    if key.is_empty() {
        Err(HandlerError::new(
            "invalid_request",
            "request_key must be nonempty",
        ))
    } else {
        Ok(())
    }
}
fn unknown_move() -> HandlerError {
    HandlerError::new("unknown_move", "no local move has that cut_id")
}

impl ProjectsHandler {
    /// Bound each SQL step by the served-read budget and leave time to reply
    /// before the caller's operator-confirmed move deadline.
    pub(super) async fn move_sql<T: Send + 'static>(
        &self,
        received: Instant,
        job: impl FnOnce(&Self) -> Result<T, HandlerError> + Send + 'static,
    ) -> Result<T, HandlerError> {
        let Some(handler) = self.this.get().and_then(std::sync::Weak::upgrade) else {
            // By-value test handlers do not install a self-handle.
            return job(self);
        };
        let deadline = (Instant::now() + super::agent_reads::SERVED_READ_DEADLINE)
            .min(received + OPERATOR_BOUND);
        let expired = || {
            HandlerError::new(
                "storage_error",
                "move SQL deadline expired; retry to observe the committed state",
            )
        };
        // An in-flight transaction cannot be cancelled. Keep it tracked for
        // draining even if the caller is no longer waiting for its reply.
        let result = crate::catalog_sql::run(self.served_reads.tracked(move || {
            if Instant::now() >= deadline {
                return Err(expired());
            }
            job(&handler)
        }));
        timeout_at(deadline, result).await.map_err(|_| expired())?
    }

    pub(super) fn move_refs(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        let request: RefsRequest = parse(params)?;
        let row = self
            .with_store(|s| s.agent_move(request.cut_id.as_str()))?
            .ok_or_else(unknown_move)?;
        // A restore row is admitted before the archive's sealed plan is
        // unpacked into `plan.participants`. Refuse until those refs exist so
        // callers never see `plan_malformed` on an early lookup.
        if row.kind == Some(entorhinal_core::move_store::MoveKind::Restore)
            && !row.plan["participants"].is_array()
        {
            return Err(unknown_move());
        }
        // Move, archive, and unpacked restore checkpoints keep the routed refs
        // in `plan.participants`. Read that frozen set, not bindings that can
        // change after admission.
        let plan: RefsPlan = serde_json::from_value(row.plan)
            .map_err(|e| HandlerError::new("plan_malformed", e.to_string()))?;
        let refs: std::collections::BTreeSet<_> = plan
            .participants
            .into_iter()
            .flat_map(|p| p.refs)
            .filter(|r| {
                !matches!(
                    r.ref_kind.as_str(),
                    "agent" | PACKAGE_CLOSURE_KIND | SESSION_BINDINGS_KIND
                )
            })
            .collect();
        encode_result(json!({"cutId":request.cut_id,"agentId":row.agent_id,"refs":refs}))
    }

    pub(super) fn move_status(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        let request: StatusRequest = parse(params)?;
        let (view, row) = self.with_store(|s| {
            let mut view = s.move_status_view(&request.cut_id)?;
            if let Some(view) = &mut view {
                show_receiver_hold(s, view, (self.clock)());
            }
            Ok((view, s.agent_move_snapshot(&request.cut_id)?))
        })?;
        let mut view = view.ok_or_else(unknown_move)?;
        if let Some(row) = &row {
            crate::move_source::keep_copy::show_fact(&mut view, row);
            show_skipped(&mut view, row);
            show_losses(&mut view, row);
        }
        elapsed(&mut view, (self.clock)());
        encode_result(view)
    }

    pub(super) fn moves(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        let _: EmptyRequest = parse(params)?;
        let now_ms = (self.clock)();
        let (mut views, rows) = self.with_store(|s| {
            let mut views = s.moves_view()?;
            for view in &mut views {
                show_receiver_hold(s, view, now_ms);
            }
            Ok((views, s.list_agent_moves()?))
        })?;
        for view in &mut views {
            if let Some(row) = rows.iter().find(|r| view["cut_id"] == r.cut_id.as_str()) {
                crate::move_source::keep_copy::show_fact(view, row);
                show_skipped(view, row);
                show_losses(view, row);
            }
            elapsed(view, (self.clock)());
        }
        encode_result(json!({"moves":views}))
    }

    pub(super) async fn confirm_move_control(
        &self,
        summary: &str,
        key: RouteKey,
        received: Instant,
    ) -> Result<ConfirmationGuard, HandlerError> {
        let mut guard = ConfirmationGuard::take(&self.confirmation_slot, key)?;
        if !self.route_admissions().contains_key(&key) {
            return Err(OperatorConfirmError::Declined.into());
        }
        let device = self
            .admission_for(key)
            .paired_move_device()
            .map(str::to_owned);
        let summary = format!("{summary}{}", self.paired_prompt_suffix(device.as_deref()));
        tokio::select! {
            biased;
            _ = guard.cancelled.wait_for(|closed| *closed) => return Err(OperatorConfirmError::Declined.into()),
            result = timeout_at(received + OPERATOR_BOUND, self.operator_confirmer.confirm_operator(&summary, key)) => {
                result.map_err(|_| HandlerError::from(OperatorConfirmError::Declined))??;
            }
        }
        if Instant::now() >= received + OPERATOR_BOUND || *guard.cancelled.borrow() {
            return Err(OperatorConfirmError::Declined.into());
        }
        Ok(guard)
    }

    pub(super) async fn abort_move(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let admission = self.admission_for(key);
        super::refuse_flow_write(ABORT, admission.flow_id.as_deref())?;
        let direct = admission.principal == Some(Principal::Direct);
        let paired_device = admission.paired_move_device().is_some();
        if !direct && !paired_device && !self.move_orchestrator(&admission).await {
            return Err(HandlerError::new(
                "caller_forbidden",
                "caller cannot abort moves",
            ));
        }
        let request: AbortRequest = parse(params)?;
        require_key(&request.request_key)?;
        let cut = request.cut_id.clone();
        let row = self
            // The move-only read: an archive or restore cut is not a move, so it
            // answers unknown_move and never reaches the move abort.
            .move_sql(received, move |handler| {
                handler.with_store(|s| s.agent_move_snapshot(&cut))
            })
            .await?
            .ok_or_else(unknown_move)?;
        if row.abort_stuck() && !direct {
            return Err(HandlerError::new(
                "caller_forbidden",
                "only Direct can retry a stuck abort with operator confirmation",
            ));
        }
        if row.step.is_terminal() && row.step != entorhinal_core::move_store::MoveStep::Aborted
            || !row.step.is_terminal() && !row.before_boundary()
        {
            return Err(HandlerError {
                code: "invalid_state".into(),
                message: "move cannot be aborted at this step".into(),
                detail: Some(json!({"cut_id":row.cut_id,"side":row.side,"step":row.step})),
            });
        }
        if row.step == entorhinal_core::move_store::MoveStep::Aborted
            || row.abort_requested.is_some() && !row.abort_stuck()
        {
            return self
                .move_sql(received, move |handler| {
                    handler.move_status(json!({"cut_id":row.cut_id}))
                })
                .await;
        }
        let guard = if direct || paired_device {
            use entorhinal_core::prompt_text::quote_verbatim as quote;
            let verb = if row.abort_stuck() {
                "retry stuck abort of"
            } else {
                "abort"
            };
            Some(
                self.confirm_move_control(
                    &format!(
                        "{verb} move {} for Fonso {}",
                        quote(&row.cut_id),
                        quote(&row.agent_id)
                    ),
                    key,
                    received,
                )
                .await?,
            )
        } else {
            None
        };
        let cut = request.cut_id.clone();
        self.move_sql(received, move |handler| {
            if guard.as_ref().is_some_and(|g| *g.cancelled.borrow()) {
                return Err(OperatorConfirmError::Declined.into());
            }
            handler.with_agent_store(|s| s.request_agent_move_abort(&cut, (handler.clock)()))
        })
        .await?;
        self.start_move_driver();
        self.move_wake.notify_waiters();
        self.move_sql(received, move |handler| {
            handler.move_status(json!({"cut_id":request.cut_id}))
        })
        .await
    }

    pub(super) async fn set_lid_close_moves(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let admission = self.admission_for(key);
        super::refuse_flow_write(SET_LID, admission.flow_id.as_deref())?;
        if admission.principal != Some(Principal::Direct) {
            return Err(HandlerError::new(
                "caller_forbidden",
                "lid-close move settings require Direct",
            ));
        }
        let request: SettingRequest = parse(params)?;
        require_key(&request.request_key)?;
        let setting = MoveSetting {
            lid_close_moves: request.enabled,
        };
        if self
            .move_sql(received, |handler| {
                handler.with_store(RegistryStore::move_setting)
            })
            .await?
            != setting
        {
            let guard = self
                .confirm_move_control(
                    &format!(
                        "turn lid-close moves {} on this machine",
                        if request.enabled { "on" } else { "off" }
                    ),
                    key,
                    received,
                )
                .await?;
            self.move_sql(received, move |handler| {
                if *guard.cancelled.borrow() {
                    return Err(OperatorConfirmError::Declined.into());
                }
                handler.with_store(|s| s.set_move_setting(setting))
            })
            .await?;
        }
        encode_result(setting)
    }
}
/// Supplement a published source checkpoint from the authenticated local KV cache.
pub(super) fn show_receiver_hold(store: &RegistryStore, view: &mut Value, now_ms: i64) {
    if view["side"] != "source" || view["step"] != "published" || !view["hold"].is_null() {
        return;
    }
    let (Some(peer), Some(cut)) = (view["peer"].as_str(), view["cut_id"].as_str()) else {
        return;
    };
    // The hub watcher authenticates the record before caching it. A held or
    // refused revision must not surface an older accepted hold.
    let Ok(Some(row)) = store.hub_kv_cached(&hub_moves::node_hold_key(peer)) else {
        return;
    };
    if row.integrity_failed || row.accepted_revision != Some(row.revision) {
        return;
    }
    let Some(body) = row.body else { return };
    let Ok(node) = serde_json::from_value::<hub_moves::NodeHold>(body) else {
        return;
    };
    let Some(entry) = node.holds.get(cut).filter(|entry| entry.fresh(now_ms)) else {
        return;
    };
    // Desktop uses module_id to distinguish a receiver hold from an unreachable peer.
    let mut hold = json!({"module_id":"entorhinal","op":entry.op,"code":entry.code});
    if let Some(message) = &entry.message {
        hold["message"] = json!(message);
    }
    view["hold"] = hold;
}

/// The public move view leaves out the private plan, so copy out the one plan
/// fact an operator needs: which participants this receiver skipped because
/// they are not installed here.
fn show_skipped(view: &mut Value, row: &entorhinal_core::move_store::AgentMove) {
    let skipped = super::move_receiver::skipped_participants(row);
    if !skipped.is_empty() {
        view["skipped_participants"] = json!(skipped);
    }
}
/// Add import drops to any optional-skip losses already in the status view.
fn show_losses(view: &mut Value, row: &entorhinal_core::move_store::AgentMove) {
    let losses = super::move_receiver::import_losses(row);
    if !losses.is_empty() {
        if let Some(existing) = view["losses"].as_array_mut() {
            existing.extend(losses);
        } else {
            view["losses"] = json!(losses);
        }
    }
}
pub(crate) fn elapsed(value: &mut Value, now: i64) {
    if let Some(since) = value["waiting_since_ms"].as_i64() {
        value["waiting_ms"] = json!(now.saturating_sub(since).max(0));
    }
}

#[cfg(test)]
mod tests {
    use super::super::{
        agent_ops::OperatorConfirmer,
        sessions::{FakeResolver, ProviderResolution, ORCHESTRATOR_CAPABILITY},
        tests::{flow_stamp, reserved, scratch_descriptor},
        RouteAdmission, WireRequest,
    };
    use super::*;
    use async_trait::async_trait;
    use entorhinal_core::move_store::{AgentMove, MoveSide, MoveStep};
    use std::sync::{Arc, Mutex};
    use subc_client_rs::HandlerOutcome;
    const DIRECT: RouteKey = (110, 1);
    const ORCH: RouteKey = (111, 1);
    const OTHER: RouteKey = (112, 1);
    const FLOW: RouteKey = (113, 1);

    struct Prompt {
        summaries: Mutex<Vec<String>>,
        answer: Result<(), OperatorConfirmError>,
    }
    #[async_trait]
    impl OperatorConfirmer for Prompt {
        async fn confirm_operator(
            &self,
            summary: &str,
            _: RouteKey,
        ) -> Result<(), OperatorConfirmError> {
            self.summaries.lock().unwrap().push(summary.into());
            let _ = crate::catalog_sql::tests::SQL_ENTERED.try_with(|entered| {
                // Ignore the pre-confirmation read so the probe sees the write.
                let entered = entered.notified();
                tokio::pin!(entered);
                let _ = crate::catalog_sql::tests::poll(entered.as_mut());
            });
            self.answer
        }
    }
    struct Fixture {
        handler: Arc<ProjectsHandler>,
        prompt: Arc<Prompt>,
        dir: std::path::PathBuf,
    }
    impl Fixture {
        fn new(answer: Result<(), OperatorConfirmError>) -> Self {
            let (dir, descriptor) = scratch_descriptor("move-ops");
            let prompt = Arc::new(Prompt {
                summaries: Mutex::new(vec![]),
                answer,
            });
            let mut handler = ProjectsHandler::with_runtime("0123456789abcdef".into(), || 700);
            *handler.store.lock().unwrap() = Some(RegistryStore::open(&descriptor).unwrap());
            handler.operator_confirmer = prompt.clone();
            let resolver = FakeResolver::new();
            resolver.set(
                ORCHESTRATOR_CAPABILITY,
                ProviderResolution::Provider("orchestrator".into()),
            );
            handler.provider_resolver = resolver;
            for (key, principal) in [
                (DIRECT, Principal::Direct),
                (ORCH, reserved("orchestrator")),
                (OTHER, reserved("engram")),
            ] {
                handler
                    .route_admissions()
                    .insert(key, RouteAdmission::from_bind(Some(principal), None));
            }
            handler.route_admissions().insert(
                FLOW,
                RouteAdmission::from_bind(Some(Principal::Direct), Some(&flow_stamp(Some("flow")))),
            );
            Self {
                handler: Arc::new(handler),
                prompt,
                dir,
            }
        }
        fn store(&self) -> RegistryStore {
            self.handler.with_store(|s| Ok(s.clone())).unwrap()
        }
        async fn call(&self, method: &str, params: Value, key: RouteKey) -> HandlerOutcome {
            self.handler
                .handle_served_request(
                    &serde_json::to_vec(&json!({"method":method,"params":params})).unwrap(),
                    key,
                )
                .await
        }
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }
    fn result(outcome: HandlerOutcome) -> Value {
        match outcome {
            HandlerOutcome::Response(body) => {
                serde_json::from_slice::<Value>(&body).unwrap()["result"].clone()
            }
            other => panic!("{other:?}"),
        }
    }
    fn code(outcome: HandlerOutcome) -> String {
        match outcome {
            HandlerOutcome::Error { code, .. } | HandlerOutcome::ErrorWithDetail { code, .. } => {
                code
            }
            other => panic!("{other:?}"),
        }
    }
    fn row(cut: &str) -> AgentMove {
        AgentMove {
            cut_id: cut.into(),
            agent_id: cut.into(),
            side: MoveSide::Source,
            peer: "peer".into(),
            step: MoveStep::Preparing,
            plan: json!({"agent_id":cut,"from":"self","to":"peer","claim_version":0,"participants":[]}),
            request_body: Some(json!({"agent_id":cut,"to":"peer"})),
            record_version: 0,
            claim_version: Some(0),
            claim_take_body: None,
            claim_take_version: None,
            claim_landed_version: None,
            seal_sent: false,
            abort_requested: None,
            hold: None,
            cut_accept: None,
            reason: None,
            detail: None,
            request_key: Some(cut.into()),
            attempts: 0,
            activated_at_ms: None,
            created_at_ms: 1,
            updated_at_ms: 1,
            kind: None,
            archive_id: None,
            protection_ticket: None,
        }
    }

    #[tokio::test]
    async fn move_session_regression_lid_control_runs_on_the_blocking_pool() {
        let f = Fixture::new(Ok(()));
        f.handler.this.set(Arc::downgrade(&f.handler)).unwrap();
        let body = serde_json::to_vec(&json!({
            "method": SET_LID,
            "params": {"enabled": true, "request_key": "lid"}
        }))
        .unwrap();
        let (call, entered) =
            crate::catalog_sql::tests::tracked(f.handler.handle_served_request(&body, DIRECT));
        assert_eq!(result(call.await), json!({"lid_close_moves":true}));
        let entered = entered.notified();
        tokio::pin!(entered);
        assert!(
            crate::catalog_sql::tests::poll(entered.as_mut()).is_ready(),
            "lid-close control did SQL inline instead of reaching a blocking worker"
        );
    }

    #[tokio::test]
    async fn move_refs_are_frozen_sorted_session_refs_open_to_every_principal() {
        let f = Fixture::new(Ok(()));
        let cut = "0123456789abcdef0123456789abcdef";
        let mut row = row(cut);
        row.plan["participants"] = json!([
            {"module_id":"both","refs":[
                {"ref_kind":"session","ref":"z"},
                {"ref_kind":"agent","ref":cut},
                {"ref_kind":"pi","ref":"b"},
                {"ref_kind":"session","ref":"a"}
            ],"external":[]},
            {"module_id":"duplicate","refs":[{"ref_kind":"session","ref":"a"}],"external":[]},
            {"module_id":"entorhinal","refs":[
                {"ref_kind":PACKAGE_CLOSURE_KIND,"ref":cut},
                {"ref_kind":SESSION_BINDINGS_KIND,"ref":cut}
            ],"external":[]}
        ]);
        f.store().insert_agent_move(&row).unwrap();
        let generation = f.store().generation().unwrap();
        let _writer = f.handler.writer.lock().await;
        for principal in [
            Some(Principal::Direct),
            Some(reserved("orchestrator")),
            Some(reserved("other")),
            Some(Principal::Unverified),
            None,
        ] {
            for flow in [false, true] {
                f.handler.route_admissions().insert(
                    OTHER,
                    RouteAdmission::from_bind(
                        principal.clone(),
                        flow.then(|| flow_stamp(Some("flow"))).as_ref(),
                    ),
                );
                let reply = tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    f.call(REFS, json!({"cutId":cut}), OTHER),
                )
                .await
                .expect("move_refs must bypass the shared writer");
                assert_eq!(
                    result(reply),
                    json!({"cutId":cut,"agentId":cut,"refs":[
                        {"ref_kind":"pi","ref":"b"},
                        {"ref_kind":"session","ref":"a"},
                        {"ref_kind":"session","ref":"z"}
                    ]})
                );
            }
        }
        assert_eq!(f.store().generation().unwrap(), generation);
        assert_eq!(f.store().agent_move(cut).unwrap().unwrap(), row);
    }

    #[tokio::test]
    async fn move_refs_serve_archive_and_unpacked_restore_cuts_while_move_only_ops_refuse() {
        use entorhinal_core::move_store::MoveKind;

        let f = Fixture::new(Ok(()));
        let archive_cut = "11111111111111111111111111111111";
        let mut archive = row(archive_cut);
        archive.kind = Some(MoveKind::Archive);
        archive.plan["participants"] = json!([
            {"module_id":"broca","refs":[
                {"ref_kind":"broca-session","ref":"b-1"},
                {"ref_kind":"agent","ref":archive_cut}
            ],"external":[]},
            {"module_id":"occipital","refs":[{"ref_kind":"agent","ref":archive_cut}],"external":[]},
            {"module_id":"entorhinal","refs":[
                {"ref_kind":PACKAGE_CLOSURE_KIND,"ref":archive_cut},
                {"ref_kind":SESSION_BINDINGS_KIND,"ref":archive_cut}
            ],"external":[]}
        ]);
        f.store().insert_agent_move(&archive).unwrap();

        let reply = f.call(REFS, json!({"cutId":archive_cut}), OTHER).await;
        assert_eq!(
            result(reply),
            json!({"cutId":archive_cut,"agentId":archive_cut,"refs":[
                {"ref_kind":"broca-session","ref":"b-1"}
            ]})
        );
        // Move-only read and abort must stay isolated from archive cuts.
        assert_eq!(
            code(f.call(STATUS, json!({"cut_id":archive_cut}), OTHER).await),
            "unknown_move"
        );
        assert_eq!(
            code(
                f.call(
                    ABORT,
                    json!({"cut_id":archive_cut,"request_key":"iso-archive"}),
                    DIRECT
                )
                .await
            ),
            "unknown_move"
        );

        let restore_early_cut = "22222222222222222222222222222222";
        let mut restore_early = row(restore_early_cut);
        restore_early.kind = Some(MoveKind::Restore);
        restore_early.side = MoveSide::Receiver;
        restore_early.plan = json!({"from":"box-a","to":"box-b","source_cut_id":archive_cut});
        f.store().insert_agent_move(&restore_early).unwrap();
        assert_eq!(
            code(
                f.call(REFS, json!({"cutId":restore_early_cut}), OTHER)
                    .await
            ),
            "unknown_move"
        );

        let restore_unpacked_cut = "33333333333333333333333333333333";
        let mut restore_unpacked = row(restore_unpacked_cut);
        restore_unpacked.kind = Some(MoveKind::Restore);
        restore_unpacked.side = MoveSide::Receiver;
        restore_unpacked.plan = json!({
            "from":"box-a",
            "to":"box-b",
            "source_cut_id":archive_cut,
            "participants":[
                {"module_id":"broca","refs":[{"ref_kind":"broca-session","ref":"b-2"}],"external":[]},
                {"module_id":"entorhinal","refs":[{"ref_kind":SESSION_BINDINGS_KIND,"ref":restore_unpacked_cut}],"external":[]}
            ]
        });
        f.store().insert_agent_move(&restore_unpacked).unwrap();
        assert_eq!(
            result(
                f.call(REFS, json!({"cutId":restore_unpacked_cut}), OTHER)
                    .await
            ),
            json!({"cutId":restore_unpacked_cut,"agentId":restore_unpacked_cut,"refs":[
                {"ref_kind":"broca-session","ref":"b-2"}
            ]})
        );
    }

    #[tokio::test]
    async fn move_refs_refuse_unknown_cuts_members_and_malformed_cut_ids() {
        let f = Fixture::new(Ok(()));
        let cut = "0123456789abcdef0123456789abcdef";
        assert_eq!(
            code(f.call(REFS, json!({"cutId":cut}), OTHER).await),
            "unknown_move"
        );
        for params in [
            json!({"cutId":cut,"unexpected":true}),
            json!({"cut_id":cut}),
            json!({}),
            json!({"cutId":12}),
            json!({"cutId":""}),
            json!({"cutId":"a".repeat(31)}),
            json!({"cutId":"a".repeat(33)}),
            json!({"cutId":"A".repeat(32)}),
            json!({"cutId":"g".repeat(32)}),
        ] {
            assert_eq!(
                code(f.call(REFS, params.clone(), OTHER).await),
                "invalid_request",
                "{params}"
            );
        }
    }

    #[test]
    fn move_refs_read_committed_plan_before_parked_database_writer_is_released() {
        use std::{sync::mpsc, thread, time::Duration};

        let f = Fixture::new(Ok(()));
        let cut = "0123456789abcdef0123456789abcdef";
        f.store().insert_agent_move(&row(cut)).unwrap();
        let (parked_tx, parked_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let (reply_tx, reply_rx) = mpsc::channel();
        let received = thread::scope(|scope| {
            let handler = &f.handler;
            let writer = scope.spawn(move || {
                handler
                    .with_store(|store| {
                        store.apply_entry("fixture", "{}", "test", None, |tx| {
                            tx.execute("UPDATE agent_move SET agent_id='uncommitted'", [])?;
                            parked_tx.send(()).unwrap();
                            // Keep the writer parked beyond the read deadline, but
                            // release it even when a regression blocks the read.
                            let _ = release_rx.recv_timeout(Duration::from_secs(60));
                            tx.execute_batch("SELECT * FROM missing_rollback_sentinel")
                        })
                    })
                    .unwrap_err();
            });
            parked_rx.recv_timeout(Duration::from_secs(30)).unwrap();
            scope.spawn(move || {
                let reply = handler.handle_request(
                    &serde_json::to_vec(&json!({"method":REFS,"params":{"cutId":cut}})).unwrap(),
                    OTHER,
                );
                let _ = reply_tx.send(reply);
            });
            let received = reply_rx.recv_timeout(Duration::from_secs(30));
            release_tx.send(()).unwrap();
            writer.join().unwrap();
            received
        });
        assert_eq!(
            result(received.expect("move_refs waited for the database writer")),
            json!({"cutId":cut,"agentId":cut,"refs":[]})
        );
    }

    #[tokio::test]
    async fn served_move_controls_admit_confirm_and_bypass_shared_writer() {
        let f = Fixture::new(Ok(()));
        f.store().insert_agent_move(&row("direct")).unwrap();
        f.store().insert_agent_move(&row("relay")).unwrap();
        let generation = f.store().generation().unwrap();
        let _writer = f.handler.writer.lock().await;
        let reply = result(
            f.call(ABORT, json!({"cut_id":"direct","request_key":"k"}), DIRECT)
                .await,
        );
        assert_eq!(reply["abort_requested"]["reason"], "operator");
        let reply = result(
            f.call(ABORT, json!({"cut_id":"relay","request_key":"k"}), ORCH)
                .await,
        );
        assert_eq!(reply["abort_requested"]["reason"], "operator");
        result(
            f.call(SET_LID, json!({"enabled":true,"request_key":"k"}), DIRECT)
                .await,
        );
        result(
            f.call(
                SET_LID,
                json!({"enabled":true,"request_key":"other"}),
                DIRECT,
            )
            .await,
        );
        result(
            f.call(
                ABORT,
                json!({"cut_id":"direct","request_key":"other"}),
                DIRECT,
            )
            .await,
        );
        assert_eq!(
            f.prompt.summaries.lock().unwrap().as_slice(),
            &[
                "abort move \"direct\" for Fonso \"direct\"",
                "turn lid-close moves on on this machine"
            ]
        );
        assert!(f.store().move_setting().unwrap().lid_close_moves);
        assert_eq!(f.store().generation().unwrap(), generation);
        let _ = result(f.call(STATUS, json!({"cut_id":"direct"}), OTHER).await);
        assert!(!result(f.call(MOVES, json!({}), OTHER).await)["moves"]
            .as_array()
            .unwrap()
            .is_empty());
        f.handler.stop_move_driver().await;
    }

    #[tokio::test]
    async fn move_controls_refuse_wrong_callers_missing_keys_and_boundary_without_writes() {
        let f = Fixture::new(Ok(()));
        let mut boundary = row("boundary");
        boundary.step = MoveStep::Releasing;
        f.store().insert_agent_move(&boundary).unwrap();
        for method in [ABORT, SET_LID] {
            let params = if method == ABORT {
                json!({"cut_id":"boundary","request_key":"k"})
            } else {
                json!({"enabled":true,"request_key":"k"})
            };
            assert_eq!(
                code(f.call(method, params.clone(), OTHER).await),
                "caller_forbidden"
            );
            assert_eq!(
                code(f.call(method, params, FLOW).await),
                "flow_scope_not_admitted"
            );
            let params = if method == ABORT {
                json!({"cut_id":"boundary"})
            } else {
                json!({"enabled":true})
            };
            assert_eq!(
                code(f.call(method, params, DIRECT).await),
                "invalid_request"
            );
        }
        assert_eq!(
            code(
                f.call(SET_LID, json!({"enabled":true,"request_key":"k"}), ORCH)
                    .await
            ),
            "caller_forbidden"
        );
        assert_eq!(
            code(
                f.call(
                    ABORT,
                    json!({"cut_id":"boundary","request_key":"k"}),
                    DIRECT
                )
                .await
            ),
            "invalid_state"
        );
        assert_eq!(f.store().agent_move("boundary").unwrap().unwrap(), boundary);
        assert!(f.prompt.summaries.lock().unwrap().is_empty());
        assert_eq!(
            code(f.call(STATUS, json!({"cut_id":"missing"}), OTHER).await),
            "unknown_move"
        );
        assert_eq!(
            code(f.call(MOVES, json!({"unexpected":true}), OTHER).await),
            "invalid_request"
        );
        for method in [super::super::move_admission::MOVE, ABORT, SET_LID] {
            assert_eq!(
                f.handler
                    .execute(
                        WireRequest {
                            method: method.into(),
                            params: json!({})
                        },
                        DIRECT
                    )
                    .unwrap_err()
                    .code,
                "served_path_required"
            );
        }
    }

    #[tokio::test]
    async fn move_controls_presence_failure_and_aborted_noop_preserve_state() {
        let f = Fixture::new(Err(OperatorConfirmError::PresenceUnavailable));
        f.store().insert_agent_move(&row("cut")).unwrap();
        assert_eq!(
            code(
                f.call(ABORT, json!({"cut_id":"cut","request_key":"k"}), DIRECT)
                    .await
            ),
            "operator_presence_unavailable"
        );
        assert_eq!(
            code(
                f.call(SET_LID, json!({"enabled":true,"request_key":"k"}), DIRECT)
                    .await
            ),
            "operator_presence_unavailable"
        );
        assert!(f
            .store()
            .agent_move("cut")
            .unwrap()
            .unwrap()
            .abort_requested
            .is_none());
        assert!(!f.store().move_setting().unwrap().lid_close_moves);
        let mut aborted = row("aborted");
        aborted.step = MoveStep::Aborted;
        f.store().insert_agent_move(&aborted).unwrap();
        result(
            f.call(ABORT, json!({"cut_id":"aborted","request_key":"k"}), DIRECT)
                .await,
        );
        assert_eq!(f.store().agent_move("aborted").unwrap().unwrap(), aborted);
        assert_eq!(f.prompt.summaries.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn stuck_abort_retry_requires_direct_confirmation() {
        let f = Fixture::new(Ok(()));
        let mut stuck = row("stuck");
        stuck.abort_requested = Some(json!({"reason":"operator","detail":null}));
        stuck.hold = Some(
            json!({"state":"stuck","op":"agent_data.abort","module_id":"data","code":"digest_mismatch","reason":"undo_digest_mismatch"}),
        );
        f.store().insert_agent_move(&stuck).unwrap();
        assert_eq!(
            code(
                f.call(ABORT, json!({"cut_id":"stuck","request_key":"k"}), ORCH)
                    .await
            ),
            "caller_forbidden"
        );
        assert_eq!(f.store().agent_move("stuck").unwrap().unwrap(), stuck);
        result(
            f.call(ABORT, json!({"cut_id":"stuck","request_key":"k"}), DIRECT)
                .await,
        );
        assert_eq!(
            f.prompt.summaries.lock().unwrap().as_slice(),
            &["retry stuck abort of move \"stuck\" for Fonso \"stuck\""]
        );
        f.handler.stop_move_driver().await;
    }

    #[tokio::test]
    async fn move_ops_answer_unknown_move_for_archive_and_restore_cuts() {
        use entorhinal_core::move_store::MoveKind;
        let f = Fixture::new(Ok(()));
        let archive_cut = "0123456789abcdef0123456789abcdef";
        let restore_cut = "fedcba9876543210fedcba9876543210";
        let mut archive = row(archive_cut);
        archive.kind = Some(MoveKind::Archive);
        let mut unpacked_restore = row(restore_cut);
        unpacked_restore.side = MoveSide::Receiver;
        unpacked_restore.step = MoveStep::PickedUp;
        unpacked_restore.kind = Some(MoveKind::Restore);
        unpacked_restore.archive_id = Some(archive_cut.into());
        let mut pending_restore = row("11112222333344445555666677778888");
        pending_restore.side = MoveSide::Receiver;
        pending_restore.step = MoveStep::PickedUp;
        pending_restore.kind = Some(MoveKind::Restore);
        pending_restore.archive_id = Some(archive_cut.into());
        pending_restore.plan = json!({"archive_id": archive_cut});
        for checkpoint in [&archive, &unpacked_restore, &pending_restore] {
            f.store().insert_agent_move(checkpoint).unwrap();
        }
        for checkpoint in [&archive, &unpacked_restore, &pending_restore] {
            let cut = checkpoint.cut_id.as_str();
            assert_eq!(
                code(f.call(STATUS, json!({"cut_id":cut}), OTHER).await),
                "unknown_move"
            );
            for key in [DIRECT, ORCH] {
                assert_eq!(
                    code(
                        f.call(ABORT, json!({"cut_id":cut,"request_key":"k"}), key)
                            .await
                    ),
                    "unknown_move"
                );
            }
            assert_eq!(
                f.store().agent_move(cut).unwrap().as_ref(),
                Some(checkpoint)
            );
        }
        // `agent.move_refs` serves archive cuts and unpacked restore cuts so
        // participants can check idle turns and map refs, while a restore
        // before manifest unpack still answers `unknown_move`.
        for checkpoint in [&archive, &unpacked_restore] {
            let cut = checkpoint.cut_id.as_str();
            let refs = result(f.call(REFS, json!({"cutId":cut}), OTHER).await);
            assert_eq!(refs["cutId"], cut);
            assert_eq!(refs["agentId"], checkpoint.agent_id);
        }
        assert_eq!(
            code(
                f.call(REFS, json!({"cutId":pending_restore.cut_id}), OTHER)
                    .await
            ),
            "unknown_move"
        );
        assert_eq!(
            result(f.call(MOVES, json!({}), OTHER).await),
            json!({"moves":[]})
        );
        assert!(f.prompt.summaries.lock().unwrap().is_empty());
    }
}
