use super::*;
use crate::consent::{CardContext, ConsentCall, ConsentDecision};
use cortexkit_role_tool_provider::catalog::composition_digest;
use entorhinal_core::agent::consent::{
    AuditRow, Authorization, ConsentCommit, ConsentRequest, GrantClass, RequestIdentity,
    RequestState, StandingGrant,
};
use entorhinal_core::agent::{consent::ConsentWrite, AgentMutationError};
use entorhinal_core::RegistryStore;
use tokio::time::Instant;

pub(crate) fn pending(id: Option<String>) -> HandlerError {
    HandlerError {
        code: "consent_pending".into(),
        message: "consent has not settled; retry with the same request key".into(),
        detail: Some(json!({"elicitation_id":id})),
    }
}

fn consent_lost(message: impl Into<String>) -> HandlerError {
    HandlerError::new("consent_lost", message)
}

/// The card's id and answer for the audit. When nobody chose an option, the
/// answer says why instead: `expired`, `lost`, or `none`. It is never `deny`,
/// which would claim that a person refused.
pub(crate) fn card_evidence(saved: Option<&ConsentRequest>, refusal: &str) -> Authorization {
    let choice = saved
        .and_then(|row| row.settlement.as_ref())
        .and_then(|settlement| settlement.choice.clone());
    Authorization::Card {
        id: saved
            .and_then(|row| row.elicitation_id.clone())
            .unwrap_or_default(),
        answer: choice.unwrap_or_else(|| {
            match refusal {
                "consent_expired" => "expired",
                "consent_lost" => "lost",
                _ => "none",
            }
            .into()
        }),
    }
}

fn approval_grant(
    plan: &ConsentWrite,
    choice: &str,
) -> Result<Option<(GrantClass, String)>, HandlerError> {
    if choice == "approve_once" {
        return Ok(None);
    }
    let scope = plan.scope_id.as_deref().filter(|s| !s.is_empty());
    let valid = match (choice, plan.tool.as_str(), plan.grant_class.as_ref()) {
        ("approve_always_workspace", "projects_register", Some(GrantClass::RegisterProject)) => {
            scope == plan.target["workspace_id"].as_str()
        }
        _ => false,
    };
    if !valid || scope.is_none() {
        return Err(HandlerError::new(
            "invalid_reply",
            "approval choice does not match this action's grant class and scope",
        ));
    }
    Ok(plan.grant_class.zip(scope.map(str::to_owned)))
}

fn new_grant_id() -> Result<String, HandlerError> {
    let mut bytes = [0; 16];
    getrandom::getrandom(&mut bytes)
        .map_err(|_| HandlerError::new("entropy_unavailable", "cannot allocate grant id"))?;
    Ok(format!("grant:{:032x}", u128::from_be_bytes(bytes)))
}

fn load_request(
    store: &RegistryStore,
    identity: &RequestIdentity,
) -> Result<Option<ConsentRequest>, HandlerError> {
    store
        .consent_request(identity)
        .map_err(|error| consent_lost(format!("stored consent request could not be read: {error}")))
}

/// Like `card_evidence`, but reads the request again. The call that failed may
/// itself have filed the card or saved its answer.
fn latest_card_evidence(
    store: &RegistryStore,
    identity: &RequestIdentity,
    refusal: &str,
) -> Result<Authorization, HandlerError> {
    let saved = load_request(store, identity)?;
    Ok(card_evidence(saved.as_ref(), refusal))
}

fn terminal_outcome(row: &ConsentRequest) -> Result<Value, HandlerError> {
    row.outcome
        .clone()
        .ok_or_else(|| consent_lost("stored terminal consent request has no outcome"))
}

fn core_result(body: &[u8]) -> Result<Value, HandlerError> {
    let envelope: Value = serde_json::from_slice(body).map_err(|error| {
        HandlerError::new(
            "invalid_reply",
            format!("core returned invalid JSON: {error}"),
        )
    })?;
    envelope
        .get("result")
        .filter(|result| result.is_object())
        .cloned()
        .ok_or_else(|| HandlerError::new("invalid_reply", "core reply has no result object"))
}

fn validate_plan(plan: &ConsentWrite, tool: AgentTool, digest: &str) -> Result<(), HandlerError> {
    if plan.tool != tool.name || composition_digest(&plan.arguments).ok().as_deref() != Some(digest)
    {
        return Err(consent_lost(
            "stored consent plan does not match its request arguments",
        ));
    }
    let required = match tool.name {
        "projects_create_workspace" => Some(&plan.target["workspace_id"]),
        "projects_register" => Some(&plan.target["dir"]),
        _ => None,
    };
    if required.is_some_and(|value| value.as_str().is_none()) {
        return Err(consent_lost(
            "stored consent plan is missing its write target",
        ));
    }
    Ok(())
}

pub(crate) fn replay(value: Value) -> Result<Vec<u8>, HandlerError> {
    if !value.is_object() {
        return Err(consent_lost("stored consent outcome is not an object"));
    }
    if let Some(error) = value.get("error") {
        return Err(HandlerError {
            code: error["code"]
                .as_str()
                .filter(|code| !code.is_empty())
                .ok_or_else(|| consent_lost("stored refusal has no error code"))?
                .into(),
            message: error["message"]
                .as_str()
                .ok_or_else(|| consent_lost("stored refusal has no error message"))?
                .into(),
            detail: error.get("detail").cloned().filter(|v| !v.is_null()),
        });
    }
    encode_tool_reply(value)
}

impl ProjectsHandler {
    pub(super) async fn execute_agent_tool(
        &self,
        tool: AgentTool,
        mut arguments: Map<String, Value>,
        admission: RouteAdmission,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        use crate::agent_requests::Mode;
        use entorhinal_core::agent::consent::CardPolicy;

        let mode = self.agent_requests.get();
        let stamp = admission
            .claim_scope()
            .expect("admit_agent_tool established a stamped agent scope for this call");
        let caller = stamp
            .attributes
            .agent_id
            .as_deref()
            .expect("admit_agent_tool established a nonempty stamped caller agent id");
        let mut store = self.with_store(|s| Ok(s.clone()))?;
        let identity = RequestIdentity {
            agent_id: caller.into(),
            tool: tool.name.into(),
            // validate_request_key has already checked this field; refusing here
            // too keeps a missing or non-string key from ever reaching a write.
            request_key: match arguments.remove("request_key") {
                Some(Value::String(key)) => key,
                _ => {
                    return Err(HandlerError::new(
                        "invalid_request_key",
                        "request_key must be a string",
                    ))
                }
            },
        };
        let arguments = Value::Object(arguments);
        let digest = composition_digest(&arguments).expect("arguments is a serde_json::Value parsed from valid JSON, which has a canonical encoding");
        let saved = load_request(&store, &identity)?;
        if let Some(saved) = &saved {
            if saved.args_digest != digest {
                return Err(HandlerError::new(
                    "request_key_conflict",
                    "request key has different arguments",
                ));
            }
            if saved.state != RequestState::Awaiting {
                return replay(terminal_outcome(saved)?);
            }
        }
        let mut checked = arguments
            .as_object()
            .expect("arguments were constructed as Value::Object in this call")
            .clone();
        checked.insert("request_key".into(), json!(identity.request_key));
        validate_arguments(tool, &checked)?;
        let Some(lease) = self.consent_coordinator.try_lease(&identity) else {
            return Err(pending(saved.and_then(|r| r.elicitation_id)));
        };
        let plan = if let Some(saved) = &saved {
            match store.consent_write_plan(&identity) {
                Ok(Some(plan)) => plan,
                // The person may already have approved this request, so a failed
                // read must leave it open for a retry with the same key.
                Err(error) => {
                    return Err(HandlerError {
                        code: "storage_error".into(),
                        message: format!(
                            "the saved consent plan could not be read; retry with the same request key: {error}"
                        ),
                        detail: Some(json!({"retryable":true})),
                    })
                }
                Ok(None) => {
                    return self.refuse_agent_write(
                        &store,
                        saved,
                        tool.name,
                        &Value::Null,
                        card_evidence(Some(saved), "consent_lost"),
                        consent_lost("awaiting request has no saved validated target"),
                    )
                }
            }
        } else {
            let mut plan =
                store.precheck_consent_write(caller, tool.name, arguments, (self.clock)())?;
            if mode == Mode::AskWithCheck {
                plan.card_policy = CardPolicy::Checked;
            }
            plan
        };
        let validated = (|| {
            validate_plan(&plan, tool, &digest)?;
            let target_kind = plan.target["kind"]
                .as_str()
                .ok_or_else(|| consent_lost("stored consent plan has no string target.kind"))?;
            let target_label = plan.target["label"]
                .as_str()
                .ok_or_else(|| consent_lost("stored consent plan has no string target.label"))?;
            Ok::<_, HandlerError>((target_kind, target_label))
        })();
        let (target_kind, target_label) = match validated {
            Ok(target) => target,
            Err(error) => {
                if let Some(saved) = saved.as_ref() {
                    return self.refuse_agent_write(
                        &store,
                        saved,
                        tool.name,
                        &plan.target,
                        card_evidence(Some(saved), &error.code),
                        error,
                    );
                }
                return Err(error);
            }
        };
        let row = ConsentRequest {
            identity,
            args_digest: digest,
            scope_ref: stamp.scope_ref.clone(),
            scope_epoch: i64::try_from(stamp.scope_epoch)
                .map_err(|_| HandlerError::new("caller_forbidden", "scope epoch out of range"))?,
            created_at_ms: (self.clock)(),
            elicitation_id: None,
            settlement: None,
            state: RequestState::Awaiting,
            outcome: None,
        };
        let mut grant = None;
        if saved.is_none() && mode == Mode::AskAllowAlways {
            if let Some((class, scope)) = plan.grant_class.zip(plan.scope_id.as_deref()) {
                let needs_drain = !self.grant_revoke_drain.ready();
                grant = store.covering_consent_grant(caller, class, scope)?;
                if needs_drain && grant.is_some() {
                    let slot = std::sync::Arc::downgrade(&self.store);
                    drop(store);
                    let drained = self.grant_revoke_drain.wait(deadline).await;
                    store = crate::consent::open_store(&slot)?;
                    // The initial drain may have revoked the grant we found.
                    grant = if drained {
                        store.covering_consent_grant(caller, class, scope)?
                    } else {
                        None
                    };
                }
            }
        }
        let mut attempt = None;
        let mut granted = None;
        let authorization = if saved.is_none() && mode == Mode::NoQuestion {
            Authorization::AgentRequestsNoQuestion
        } else if let Some(grant) = grant {
            Authorization::Grant { id: grant.id }
        } else {
            let caller_name = store
                .agent_row(caller)?
                .ok_or_else(|| consent_lost("requesting Fonso row disappeared before consent"))?
                .name;
            let kind_title = match plan.target["domain"].as_str() {
                Some(domain) => store.project_kind_title(domain)?,
                None => None,
            };
            let slot = std::sync::Arc::downgrade(&self.store);
            // Hold no store handle while checking capabilities or waiting on
            // the card: the wait can last minutes, and a handle would keep the
            // SQLite file open after the module closes the store. Open it again
            // once the card settles.
            drop(store);
            // Older Approvals builds refuse unknown card fields. An already
            // filed card keeps the offer it had when it was first sent.
            let capabilities = if saved.is_none() {
                tokio::time::timeout_at(deadline, self.catalog_agent.consumers.catalog_list())
                    .await
                    .ok()
                    .and_then(Result::ok)
                    .and_then(|catalog| {
                        catalog
                            .modules
                            .into_iter()
                            .find(|entry| entry.module_id == "cingulate")
                            .and_then(|entry| entry.capabilities)
                    })
            } else {
                None
            };
            let provides = |capability| {
                capabilities
                    .as_ref()
                    .is_some_and(|caps| caps.provides.iter().any(|name| name == capability))
            };
            let everyday = tool.name == "projects_register"
                && provides(crate::consent::CARD_CHECK_SETTING_CAPABILITY);
            let context = CardContext {
                caller_label: caller_name,
                target_kind: target_kind.into(),
                target_label: target_label.into(),
                target_scope: plan.target.clone(),
                approves_folder: plan.approves_folder(),
                applies_to_every_computer: false,
                everyday,
                words: provides(crate::consent_words::CAPABILITY),
                consumer_words: Default::default(),
                kind_title,
                policy: plan.card_policy,
            };
            let obtained = self
                .consent_coordinator
                .obtain_leased(
                    ConsentCall {
                        store: slot.clone(),
                        connector: self.consent_connector.as_ref(),
                        stamp,
                        deadline,
                        now_ms: &self.clock,
                    },
                    &row,
                    &context,
                    Some(&plan),
                    lease,
                )
                .await;
            store = crate::consent::open_store(&slot)?;
            attempt = Some(match obtained {
                Ok(attempt) => attempt,
                Err(error) => {
                    let error = HandlerError::from(error);
                    if matches!(error.code.as_str(), "invalid_reply" | "consent_lost") {
                        return self.refuse_agent_write(
                            &store,
                            &row,
                            tool.name,
                            &plan.target,
                            latest_card_evidence(&store, &row.identity, &error.code)?,
                            error,
                        );
                    }
                    return Err(error);
                }
            });
            match &attempt
                .as_ref()
                .expect(
                    "this call assigned a consent attempt immediately before reading its decision",
                )
                .decision
            {
                ConsentDecision::Pending(id) => return Err(pending(id.clone())),
                ConsentDecision::Replay(outcome) => return replay(outcome.clone()),
                ConsentDecision::Refused("consent_unavailable") => {
                    return Err(HandlerError::new(
                        "consent_unavailable",
                        "Cingulate is unavailable",
                    ))
                }
                ConsentDecision::Refused(code) => {
                    let saved = load_request(&store, &row.identity)?.ok_or_else(|| {
                        consent_lost("consent request disappeared before its refusal was recorded")
                    })?;
                    return self.refuse_agent_write(
                        &store,
                        &row,
                        tool.name,
                        &plan.target,
                        card_evidence(Some(&saved), code),
                        HandlerError::new(code, "consent did not authorize the write"),
                    );
                }
                ConsentDecision::Approved(answer) => {
                    let approval = (|| {
                        let choice = answer
                            .choice
                            .as_deref()
                            .filter(|choice| {
                                matches!(*choice, "approve_once" | "approve_always_workspace")
                            })
                            .ok_or_else(|| {
                                HandlerError::new(
                                    "invalid_reply",
                                    "approved consent settlement has no approval choice",
                                )
                            })?;
                        if answer.elicitation_id.is_empty() {
                            return Err(HandlerError::new(
                                "invalid_reply",
                                "approved consent settlement has no card id",
                            ));
                        }
                        let grant = if let Some((class, scope_id)) = approval_grant(&plan, choice)?
                        {
                            Some(StandingGrant {
                                id: new_grant_id()?,
                                holder_agent_id: caller.into(),
                                class,
                                scope_id,
                                granted_at_ms: (self.clock)(),
                                card_ref: answer.elicitation_id.clone(),
                                revoked_at_ms: None,
                            })
                        } else {
                            None
                        };
                        Ok::<_, HandlerError>((choice.to_owned(), grant))
                    })();
                    let (choice, grant) = match approval {
                        Ok(approval) => approval,
                        Err(error) => {
                            return self.refuse_agent_write(
                                &store,
                                &row,
                                tool.name,
                                &plan.target,
                                Authorization::Card {
                                    id: answer.elicitation_id.clone(),
                                    answer: answer.choice.clone().unwrap_or_default(),
                                },
                                error,
                            )
                        }
                    };
                    granted = grant;
                    Authorization::Card {
                        id: answer.elicitation_id.clone(),
                        answer: choice,
                    }
                }
            }
        };
        // Exclude other calls on this request key until the database commits
        // its applied or refused outcome. Card calls hold that exclusion in
        // the attempt; calls without a card keep their original lease here.
        let commit = ConsentCommit {
            request: row.clone(),
            authorization: authorization.clone(),
            action: tool.name.into(),
            target: json!(plan),
            granted,
            now_ms: (self.clock)(),
        };
        let result = self
            .consent_write_wait(plan.clone(), commit, deadline)
            .await;
        let outcome = match result {
            Ok(body) => replay(core_result(&body)?).map_err(|error| {
                if error.code == "consent_lost" {
                    HandlerError::new("invalid_reply", error.message)
                } else {
                    error
                }
            }),
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "consent_stale"
                        | "gone"
                        | "project_exists"
                        | "workspace_exists"
                        | "invalid_reply"
                        | "consent_lost"
                ) =>
            {
                let error = if matches!(
                    error.code.as_str(),
                    "gone" | "consent_stale" | "invalid_reply" | "consent_lost"
                ) {
                    error
                } else {
                    HandlerError::new("consent_stale", error.message)
                };
                self.refuse_agent_write(&store, &row, tool.name, &plan.target, authorization, error)
            }
            Err(error) => Err(error),
        };
        drop(attempt);
        outcome
    }

    pub(crate) fn refuse_agent_write(
        &self,
        store: &RegistryStore,
        row: &ConsentRequest,
        action: &str,
        target: &Value,
        authorization: Authorization,
        error: HandlerError,
    ) -> Result<Vec<u8>, HandlerError> {
        refuse_write(
            store,
            row,
            action,
            target,
            authorization,
            error,
            (self.clock)(),
        )
    }
}

pub(crate) fn refuse_write(
    store: &RegistryStore,
    row: &ConsentRequest,
    action: &str,
    target: &Value,
    authorization: Authorization,
    error: HandlerError,
    now: i64,
) -> Result<Vec<u8>, HandlerError> {
    let outcome =
        json!({"error":{"code":error.code,"message":error.message,"detail":error.detail}});
    let saved_outcome = store.consent_transaction(|tx| {
        let saved = tx.begin_request(row).map_err(|error| {
            if error.code == "request_key_conflict" {
                error
            } else {
                AgentMutationError {
                    code: "consent_lost".into(),
                    message: format!(
                        "stored consent request could not be read or retained: {error}"
                    ),
                    detail: None,
                }
            }
        })?;
        if saved.state != RequestState::Awaiting {
            return saved.outcome.ok_or_else(|| AgentMutationError {
                code: "consent_lost".into(),
                message: "stored terminal consent request has no outcome".into(),
                detail: None,
            });
        }
        tx.finish_request(
            &row.identity,
            &row.args_digest,
            RequestState::Refused,
            &outcome,
        )?;
        tx.append_audit(&AuditRow {
            row_id: 0,
            time_ms: now,
            agent_id: row.identity.agent_id.clone(),
            action: action.into(),
            target: target.clone(),
            authorization,
            outcome: outcome.clone(),
        })?;
        Ok(outcome)
    })?;
    replay(saved_outcome)
}

#[cfg(test)]
#[path = "tool_writes_tests.rs"]
mod tests;
