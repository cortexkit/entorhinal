use super::{pin_conflict, Change, InstallApprovalWrite, InstalledBy, Proposal};
use crate::agent_requests::Mode;
use crate::consent::{CardContext, ConsentCall, ConsentDecision};
use crate::tool_provider::{encode_tool_reply, writes};
use crate::{invalid_params, HandlerError, ProjectsHandler, RouteAdmission};
use entorhinal_core::agent::consent::{
    Authorization, CardPolicy, ConsentRequest, ConsentWrite, RequestIdentity, RequestState,
};
use entorhinal_core::catalog_agent::{mint_connect_ref, PreparedPlan};
use entorhinal_core::catalog_install_target::InstallApprovalSource;
use entorhinal_core::RegistryStore;
use serde_json::{json, Map, Value};
use std::sync::Arc;
use tokio::time::{timeout_at, Instant};

const TOOL: &str = "catalog_install";

/// The identity for a new proposal, whose `key` is made from the tool arguments
/// and a counter that rises when the computer's install set changes. Every new
/// proposal carries a numeric suffix so a refused row never occupies 0.1.184's
/// unsuffixed key (whose rollback replay path assumes any non-awaiting row was
/// installed), while awaiting rows are still found by prefix across versions.
fn unused_identity(
    store: &RegistryStore,
    caller: &str,
    key: String,
) -> Result<RequestIdentity, HandlerError> {
    let mut refused = 0_u32;
    loop {
        let identity = RequestIdentity {
            agent_id: caller.into(),
            tool: TOOL.into(),
            request_key: format!("{key}:{refused:010}"),
        };
        if !store
            .consent_request(&identity)?
            .is_some_and(|request| request.state == RequestState::Refused)
        {
            return Ok(identity);
        }
        refused += 1;
    }
}

/// Refusals raised before the install is written, which repeating the same
/// request can only meet again. Any other failure may pass, or may leave the
/// write's outcome unknown, so its request stays open for a retry.
fn refused_for_good(code: &str) -> bool {
    matches!(
        code,
        "card_changed"
            | "consent_declined"
            | "consent_expired"
            | "consent_lost"
            | "gone"
            | "invalid_reply"
            | "operator_approval_stale"
            | "package_in_use"
            | "pick_invalid"
            | "pin_conflict"
            | "presence_required"
            | "review_changed"
            | "review_expired"
            | "review_replaced"
            | "review_unknown"
    )
}

fn ends_request(
    store: &RegistryStore,
    install_key: &str,
    code: &str,
) -> Result<bool, HandlerError> {
    let Some(sent) = store.hub_attempt(install_key)? else {
        return Ok(refused_for_good(code));
    };
    let outcome = sent
        .outcome
        .as_ref()
        .and_then(|outcome| outcome.value["status"].as_str());
    Ok(match outcome {
        // The shared log may still accept this write, and applying it then
        // needs the open request. A person's "no" ends the request regardless.
        None | Some("unsettled") => matches!(code, "consent_declined" | "consent_expired"),
        // The log's answer is final: a retry only reads it again.
        Some("refused" | "head_moved" | "superseded") => true,
        Some(_) => refused_for_good(code),
    })
}

fn refused_reply(error: HandlerError) -> Result<Vec<u8>, HandlerError> {
    if error.code == "consent_declined" {
        return encode_tool_reply(json!({"state":"declined"}));
    }
    Err(error)
}

/// A saved or just proposed install request, with what its audit row records.
struct OpenRequest {
    row: ConsentRequest,
    target: Value,
    /// The key the install is written under, in the journal and the shared log.
    install_key: String,
    no_question: bool,
}

impl ProjectsHandler {
    /// Records a final refusal with its audit row and ends the request, so that
    /// the Fonso's next call makes a new proposal. Returns the error to report.
    async fn refuse_install(
        &self,
        request: &OpenRequest,
        deadline: Instant,
        error: HandlerError,
    ) -> HandlerError {
        let OpenRequest {
            row,
            target,
            install_key,
            no_question,
        } = request;
        let (row, target, install_key) = (row.clone(), target.clone(), install_key.clone());
        let (no_question, refusal) = (*no_question, error.clone());
        let now = (self.clock)();
        let recorded = self
            .install_work()
            .db_until(deadline, "record refused install", move |store| {
                let Some(saved) = store.consent_request(&row.identity)? else {
                    // The card was never filed, so there is no request to end.
                    return Ok(());
                };
                if saved.state != RequestState::Awaiting
                    || !ends_request(&store, &install_key, &refusal.code)?
                {
                    return Ok(());
                }
                let authorization = if no_question {
                    Authorization::AgentRequestsNoQuestion
                } else {
                    writes::card_evidence(Some(&saved), &refusal.code)
                };
                writes::refuse_write(&store, &row, TOOL, &target, authorization, refusal, now)?;
                Ok(())
            })
            .await;
        match recorded {
            // `refuse_write` returns the refusal it recorded as an error.
            Err(recorded) if recorded.code != "catalog_timeout" => recorded,
            _ => error,
        }
    }

    pub(crate) async fn execute_catalog_install(
        &self,
        arguments: &Map<String, Value>,
        admission: RouteAdmission,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let stamp = admission
            .claim_scope()
            .expect("tool admission requires a stamp");
        let caller = stamp.attributes.agent_id.as_ref().expect("admitted agent");
        let name = arguments["package"].as_str().expect("validated package");
        let version = arguments.get("version").and_then(Value::as_str);
        let commit = arguments.get("commit").and_then(Value::as_str);
        let hash = arguments.get("content_sha256").and_then(Value::as_str);
        let github = super::github::reference(name, version, commit, hash)?;
        if github.is_none()
            && (!entorhinal_catalog::names::map_name(name)
                .is_ok_and(|mapped| mapped.canonical == name)
                || version.is_some_and(|version| {
                    version
                        .parse::<entorhinal_catalog::semver::Version>()
                        .is_err()
                }))
        {
            return Err(HandlerError::new(
                "invalid_request",
                "give a canonical catalog package name and, optionally, one exact version",
            ));
        }
        let preparing = || {
            let mut reply = json!({"state":"preparing","package":name});
            if let Some(version) = version {
                reply["version"] = json!(version);
            }
            if let Some(commit) = commit {
                reply["version"] = json!(commit);
            }
            encode_tool_reply(reply)
        };
        let base_key = format!(
            "propose:{}:",
            entorhinal_catalog::sha256_hex(
                if github.is_some() {
                    json!([name, commit, hash, stamp.scope_ref, stamp.scope_epoch])
                } else {
                    json!([name, version, stamp.scope_ref, stamp.scope_epoch])
                }
                .to_string()
            )
        );
        let work = self.install_work();
        let arguments = json!(arguments);
        let digest = crate::hub_write::params_digest(TOOL, &arguments)?;
        let fetched = timeout_at(
            deadline,
            work.db({
                let caller = caller.clone();
                let base_key = base_key.clone();
                move |store| {
                    let revision = store.catalog_install_revision()?;
                    let saved = store.catalog_pending_proposal(&caller, &base_key)?;
                    let identity = match &saved {
                        Some((row, _)) => row.identity.clone(),
                        None => {
                            unused_identity(&store, &caller, format!("{base_key}{revision:020}"))?
                        }
                    };
                    Ok((
                        store.catalog_install_selection()?,
                        identity,
                        saved,
                        store
                            .agent_row(&caller)?
                            .ok_or_else(|| HandlerError::new("gone", "Fonso disappeared"))?
                            .name,
                    ))
                }
            }),
        )
        .await;
        let (before, identity, saved, label) = match fetched {
            Ok(result) => result?,
            Err(_) => return preparing(),
        };
        if let Some(pin) = before.closure.iter().find(|pin| pin.name == name) {
            if let Some(reference) = &github {
                if !pin.same_content(&entorhinal_core::catalog_agent::CatalogPin::github(
                    reference, false,
                )) {
                    return Err(pin_conflict(
                        name,
                        &pin.version,
                        reference.commit.clone(),
                        "(root)".into(),
                    ));
                }
            }
            if let Some(version) = version.filter(|version| *version != pin.version) {
                return Err(pin_conflict(
                    name,
                    &pin.version,
                    format!("={version}"),
                    "(root)".into(),
                ));
            }
            return encode_tool_reply(json!({"installed":true,"already":true}));
        }
        let target_key = format!(
            "{}:{}",
            if self.legacy_review_retired {
                "review-v2-tool"
            } else {
                "agent-install"
            },
            entorhinal_catalog::sha256_hex(
                json!([identity.agent_id, identity.request_key]).to_string()
            )
        );
        let install_key = target_key.clone();
        let change = if github.is_some() {
            Change::decode(
                json!({"request_key":target_key,"add":[{"name":name,"commit":commit,"content_sha256":hash}]}),
            )?
        } else {
            Change::single(target_key, name.into(), version.map(str::to_owned))?
        };
        let lease = self
            .consent_coordinator
            .try_lease(&identity)
            .ok_or_else(|| {
                writes::pending(
                    saved
                        .as_ref()
                        .and_then(|(row, _)| row.elicitation_id.clone()),
                )
            })?;
        // A plan saved while no question was needed was never shown to anyone. If
        // the setting asks now, propose again under the same identity, and with
        // it the same install key, so that the install can't be written twice.
        let asks_now = self.agent_requests.get() != Mode::NoQuestion
            && saved
                .as_ref()
                .is_some_and(|(_, write)| write.target["no_question"] == true);
        let saved = saved.filter(|_| !asks_now);
        let now = (self.clock)();
        let mut consumer_words = Default::default();
        let (row, write, mut proposal, mut detail) = if let Some((row, write)) = saved {
            if row.args_digest != digest {
                return Err(HandlerError::new(
                    "request_key_conflict",
                    "install proposal arguments changed",
                ));
            }
            if self.legacy_review_retired
                && write.target.get("review_id").is_none()
                && write.target["no_question"] != true
            {
                return Err(HandlerError::new(
                    "review_required",
                    "the install card needs a v2 review",
                ));
            }
            let proposal: Proposal =
                serde_json::from_value(write.target["proposal"].clone()).map_err(invalid_params)?;
            let detail: PreparedPlan =
                serde_json::from_value(write.target["prepared"].clone()).map_err(invalid_params)?;
            (row, write, proposal, detail)
        } else {
            let connect_ref = mint_connect_ref()?;
            let card_words = timeout_at(
                deadline,
                crate::catalog_consumer::approvals_declares(
                    self.catalog_agent.consumers.as_ref(),
                    crate::consent_words::CAPABILITY,
                ),
            )
            .await
            .unwrap_or(false);
            let (review_id, mut proposal) = if self.legacy_review_retired {
                let add = entorhinal_core::catalog_install_target::InstallAdd {
                    name: name.into(),
                    version: version.map(str::to_owned),
                    commit: commit.map(str::to_owned),
                    content_sha256: hash.map(str::to_owned),
                };
                let (id, proposal, words) = match Box::pin(self.prepare_tool_review(
                    add,
                    caller,
                    &connect_ref,
                    card_words,
                    deadline,
                ))
                .await
                {
                    Ok(review) => review,
                    Err(error) if error.code == "catalog_timeout" => return preparing(),
                    Err(error) => return Err(error),
                };
                consumer_words = words;
                (Some(id), proposal)
            } else {
                let (proposal, facts) = match timeout_at(
                    deadline,
                    work.propose_detailed(
                        change.clone(),
                        now,
                        Some(&connect_ref),
                        deadline,
                        super::ReviewUse::TextCard {
                            picks_grant: true,
                            words: card_words,
                        },
                    ),
                )
                .await
                {
                    Ok(Ok(proposal)) => proposal,
                    Ok(Err(error)) if error.code != "catalog_timeout" => return Err(error),
                    _ => return preparing(),
                };
                consumer_words = facts.card_words;
                (None, proposal)
            };
            if proposal.serializes_review() {
                let _guard = timeout_at(deadline, self.install_review_commit.clone().lock_owned())
                    .await
                    .map_err(|_| crate::catalog_sql::expired("prepare install card"))?;
                if work
                    .db_until(deadline, "pending computer install card", |store| {
                        Ok(store.catalog_pending_install_card()?.is_some())
                    })
                    .await?
                {
                    return super::pending_review_reply(false);
                }
            }
            let detail = proposal
                .review_detail
                .as_deref_mut()
                .expect("add has a review");
            // The tool uses a text-only consent card, not the app review.
            for check in &mut detail.checks {
                check.review_flow = None;
            }
            let mut detail = detail.clone();
            detail.packages = proposal.added.clone();
            if !detail
                .packages
                .iter()
                .any(|package| package.pin.name == name)
            {
                // Another writer may already have installed the requested version.
                return encode_tool_reply(json!({"installed":true,"already":true}));
            }
            let third_party = detail
                .packages
                .iter()
                .any(|package| !package.root_certified && package.pin.source.catalog().is_some());
            let contains_github = detail
                .packages
                .iter()
                .any(|p| p.pin.source.github().is_some());
            let mode = self.agent_requests.get();
            let no_question = mode == Mode::NoQuestion
                && !third_party
                && !contains_github
                && detail.picks().is_none();
            let policy = if third_party {
                CardPolicy::PublisherCheck
            } else if mode == Mode::AskWithCheck || detail.picks().is_some() {
                CardPolicy::Checked
            } else {
                CardPolicy::Once
            };
            let row = ConsentRequest {
                identity,
                args_digest: digest,
                scope_ref: stamp.scope_ref.clone(),
                scope_epoch: i64::try_from(stamp.scope_epoch).map_err(|_| {
                    HandlerError::new("caller_forbidden", "scope epoch out of range")
                })?,
                created_at_ms: now,
                elicitation_id: None,
                settlement: None,
                state: RequestState::Awaiting,
                outcome: None,
            };
            let write = ConsentWrite {
                tool: TOOL.into(),
                arguments,
                target: {
                    let mut target = json!({"package":name,"prepared":detail,"proposal":proposal,"no_question":no_question});
                    if let Some(id) = review_id {
                        target["review_id"] = json!(id);
                    }
                    target
                },
                grant_class: None,
                scope_id: None,
                folder_checkout: None,
                card_policy: policy,
            };
            (row, write, proposal, detail)
        };
        let no_question = write.target["no_question"] == true;
        let request = OpenRequest {
            row: row.clone(),
            target: json!({
                "package":name,
                "version":detail
                    .packages
                    .iter()
                    .find(|package| package.pin.name == name)
                    .map(|package| &package.pin.version),
            }),
            install_key,
            no_question,
        };
        let card;
        let manual_lease;
        let (source, card_id) = if no_question {
            manual_lease = Some(lease);
            if row.elicitation_id.is_none() {
                work.db_until(deadline, "save computer install proposal", {
                    let row = row.clone();
                    let write = write.clone();
                    move |store| {
                        Ok(store.consent_transaction(|tx| {
                            tx.begin_request(&row)?;
                            tx.save_write_plan(&row.identity, &write)
                        })?)
                    }
                })
                .await?;
            }
            (InstallApprovalSource::NoQuestion, None)
        } else {
            manual_lease = None;
            let mut applies_to_every_computer = false;
            let mut words = false;
            if row.elicitation_id.is_none() {
                let needs_picks = detail.picks().is_some();
                let capabilities =
                    match timeout_at(deadline, self.catalog_agent.consumers.catalog_list()).await {
                        Ok(Ok(catalog)) => catalog
                            .modules
                            .into_iter()
                            .find(|entry| entry.module_id == "cingulate")
                            .and_then(|entry| entry.capabilities),
                        Err(_) if needs_picks => {
                            return Err(crate::catalog_sql::expired("Cingulate capability check"));
                        }
                        Ok(Err(_)) if needs_picks => {
                            return Err(HandlerError::new(
                                "consent_unavailable",
                                "cannot check Cingulate capabilities",
                            ));
                        }
                        // The fleet label is optional; a missing advertisement is not a refusal.
                        _ => None,
                    };
                let provides = |capability| {
                    capabilities
                        .as_ref()
                        .is_some_and(|caps| caps.provides.iter().any(|name| name == capability))
                };
                if needs_picks && !provides(crate::consent::CARD_PICKS_CAPABILITY) {
                    return Err(HandlerError::new(
                        "consent_picks_unsupported",
                        "Cingulate does not support install-card picks",
                    ));
                }
                applies_to_every_computer = provides(crate::consent::CARD_APPLIES_TO_CAPABILITY);
                words = provides(crate::consent_words::CAPABILITY);
                // Approvals may have been replaced since the consumer check.
                if !provides(crate::catalog_consumer::APPROVALS_OPTION_GRANT) {
                    for picks in detail.checks.iter_mut().filter_map(|c| c.picks.as_mut()) {
                        picks.section_grants.clear();
                    }
                }
            }
            let publisher = detail
                .packages
                .iter()
                .find(|package| package.pin.name == name)
                .expect("card names root");
            let mut target_scope =
                json!({"operation":"install","fleet":true,"target":{"prepared":detail}});
            if let Some(d) = publisher.pin.source.catalog() {
                target_scope["target"]["publisher"] = json!(d.publisher_fingerprint);
            }
            if let Some(id) = write.target.get("review_id") {
                target_scope["target"]["review_id"] = id.clone();
            }
            let context = CardContext {
                caller_label: label,
                target_kind: "catalog_plan".into(),
                target_label: format!("{name}@{}", publisher.pin.version),
                target_scope,
                approves_folder: false,
                applies_to_every_computer,
                everyday: false,
                words,
                consumer_words,
                kind_title: None,
                policy: write.card_policy,
            };
            if asks_now {
                // `obtain_leased` files a card only for a request it saves itself.
                work.db_until(deadline, "replace computer install proposal", {
                    let identity = row.identity.clone();
                    move |store| Ok(store.consent_transaction(|tx| tx.delete_awaiting(&identity))?)
                })
                .await?;
            }
            let obtained = self
                .consent_coordinator
                .obtain_leased(
                    ConsentCall {
                        store: Arc::downgrade(&self.store),
                        connector: self.consent_connector.as_ref(),
                        stamp,
                        deadline,
                        now_ms: &self.clock,
                    },
                    &row,
                    &context,
                    Some(&write),
                    lease,
                )
                .await
                .map_err(HandlerError::from);
            card = match obtained {
                Ok(card) => card,
                Err(error) if matches!(error.code.as_str(), "invalid_reply" | "consent_lost") => {
                    return Err(self.refuse_install(&request, deadline, error).await)
                }
                Err(error) => return Err(error),
            };
            let answer = match &card.decision {
                ConsentDecision::Pending(id) => {
                    return encode_tool_reply(json!({"state":"waiting_for_approval","card_id":id}))
                }
                // Another call with these arguments ended the request meanwhile.
                ConsentDecision::Replay(outcome) if outcome.get("error").is_some() => {
                    return writes::replay(outcome.clone()).or_else(refused_reply)
                }
                ConsentDecision::Replay(_) => {
                    return encode_tool_reply(json!({"installed":true,"already":true}))
                }
                ConsentDecision::Refused(code) => {
                    let error = HandlerError::new(code, "consent did not authorize installation");
                    return refused_reply(self.refuse_install(&request, deadline, error).await);
                }
                ConsentDecision::Approved(answer) => answer,
            };
            if let Some(id) = write.target["review_id"].as_str() {
                proposal = match Box::pin(self.recheck_tool_review(id, caller, &change, deadline))
                    .await
                {
                    Ok(proposal) => proposal,
                    Err(error) => return Err(self.refuse_install(&request, deadline, error).await),
                };
            }
            let checked_detail = proposal.review_detail.as_deref().unwrap_or(&detail);
            let picks = checked_detail
                .picks()
                .map_or(Ok(()), |(_, picks)| picks.verify(answer).map(|_| ()))
                .map_err(HandlerError::from);
            if let Err(error) = picks {
                return Err(self.refuse_install(&request, deadline, error).await);
            }
            let checked = answer
                .picks
                .as_ref()
                .is_some_and(|picks| picks.presence.as_deref() == Some("verified"));
            (
                if checked {
                    InstallApprovalSource::CardWithComputerPresence
                } else {
                    InstallApprovalSource::CardWithoutComputerPresence
                },
                Some(answer.elicitation_id.clone()),
            )
        };
        if no_question {
            if let Some(id) = write.target["review_id"].as_str() {
                proposal = match Box::pin(self.recheck_tool_review(id, caller, &change, deadline))
                    .await
                {
                    Ok(proposal) => proposal,
                    Err(error) => return Err(self.refuse_install(&request, deadline, error).await),
                };
            }
        }
        let root = proposal
            .selection
            .pins
            .iter_mut()
            .find(|pin| pin.name == name)
            .expect("target proposal has the root");
        root.installed_by = InstalledBy::AgentRequest;
        root.card_id = card_id.clone();
        let version = root.version.clone();
        let approval = InstallApprovalWrite {
            source,
            packages: proposal
                .added
                .iter()
                .filter(|package| !package.root_certified)
                .map(|p| p.pin.clone())
                .collect(),
            review: None,
            tool_request: Some(row),
        };
        let bytes = match Box::pin(self.commit_fleet_proposal(change, proposal, approval, deadline))
            .await
        {
            Ok(bytes) => bytes,
            Err(error) if error.code == "install_review_pending" && !no_question => {
                return encode_tool_reply(json!({"state":"waiting_for_approval","card_id":card_id}))
            }
            Err(error) => return Err(self.refuse_install(&request, deadline, error).await),
        };
        let reply: Value = serde_json::from_slice(&bytes).map_err(invalid_params)?;
        if reply.get("error").is_some() {
            // The shared log accepted the install, but this computer refused its
            // own part of it, so the request has no applied outcome.
            let error = match writes::replay(reply) {
                Err(error) => error,
                Ok(bytes) => return Ok(bytes),
            };
            return Err(self.refuse_install(&request, deadline, error).await);
        }
        drop(manual_lease);
        encode_tool_reply(
            json!({"state":"installed","package":name,"version":version,"generation":reply["result"]["generation"]}),
        )
    }
}
