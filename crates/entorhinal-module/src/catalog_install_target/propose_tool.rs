use super::{pin_conflict, Change, InstallApprovalWrite, InstalledBy, Proposal};
use crate::agent_requests::Mode;
use crate::consent::{CardContext, ConsentCall, ConsentDecision};
use crate::tool_provider::encode_tool_reply;
use crate::{invalid_params, HandlerError, ProjectsHandler, RouteAdmission};
use entorhinal_core::agent::consent::{
    CardPolicy, ConsentRequest, ConsentWrite, RequestIdentity, RequestState,
};
use entorhinal_core::catalog_agent::{mint_connect_ref, PreparedPlan};
use entorhinal_core::catalog_install_target::InstallApprovalSource;
use serde_json::{json, Map, Value};
use std::sync::Arc;
use tokio::time::{timeout_at, Instant};

const TOOL: &str = "catalog_install";

impl ProjectsHandler {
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
                    Ok((
                        store.catalog_install_selection()?,
                        store.catalog_install_revision()?,
                        store.catalog_pending_proposal(&caller, &base_key)?,
                        store
                            .agent_row(&caller)?
                            .ok_or_else(|| HandlerError::new("gone", "Fonso disappeared"))?
                            .name,
                    ))
                }
            }),
        )
        .await;
        let (before, rev, saved, label) = match fetched {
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
        let identity = saved
            .as_ref()
            .map(|(row, _)| row.identity.clone())
            .unwrap_or_else(|| RequestIdentity {
                agent_id: caller.clone(),
                tool: TOOL.into(),
                request_key: format!("{base_key}{rev:020}"),
            });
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
                crate::tool_provider::writes::pending(
                    saved
                        .as_ref()
                        .and_then(|(row, _)| row.elicitation_id.clone()),
                )
            })?;
        let now = (self.clock)();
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
            let (review_id, mut proposal) = if self.legacy_review_retired {
                let add = entorhinal_core::catalog_install_target::InstallAdd {
                    name: name.into(),
                    version: version.map(str::to_owned),
                    commit: commit.map(str::to_owned),
                    content_sha256: hash.map(str::to_owned),
                };
                let (id, proposal) =
                    match Box::pin(self.prepare_tool_review(add, caller, &connect_ref, deadline))
                        .await
                    {
                        Ok(review) => review,
                        Err(error) if error.code == "catalog_timeout" => return preparing(),
                        Err(error) => return Err(error),
                    };
                (Some(id), proposal)
            } else {
                let proposal = match timeout_at(
                    deadline,
                    work.propose(
                        change.clone(),
                        now,
                        Some(&connect_ref),
                        deadline,
                        super::ReviewUse::TextCard { picks_grant: true },
                    ),
                )
                .await
                {
                    Ok(Ok(proposal)) => proposal,
                    Ok(Err(error)) if error.code != "catalog_timeout" => return Err(error),
                    _ => return preparing(),
                };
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
                policy: write.card_policy,
            };
            card = self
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
                .await?;
            let answer = match &card.decision {
                ConsentDecision::Pending(id) => {
                    return encode_tool_reply(json!({"state":"waiting_for_approval","card_id":id}))
                }
                ConsentDecision::Replay(_) => {
                    return encode_tool_reply(json!({"installed":true,"already":true}))
                }
                ConsentDecision::Refused("consent_declined") => {
                    return encode_tool_reply(json!({"state":"declined"}))
                }
                ConsentDecision::Refused(code) => {
                    return Err(HandlerError::new(
                        code,
                        "consent did not authorize installation",
                    ))
                }
                ConsentDecision::Approved(answer) => answer,
            };
            if let Some(id) = write.target["review_id"].as_str() {
                proposal =
                    Box::pin(self.recheck_tool_review(id, caller, &change, deadline)).await?;
            }
            let checked_detail = proposal.review_detail.as_deref().unwrap_or(&detail);
            if let Some((_, picks)) = checked_detail.picks() {
                picks.verify(answer)?;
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
                proposal =
                    Box::pin(self.recheck_tool_review(id, caller, &change, deadline)).await?;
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
            Err(error) => return Err(error),
        };
        drop(manual_lease);
        let reply: Value = serde_json::from_slice(&bytes).map_err(invalid_params)?;
        encode_tool_reply(
            json!({"state":"installed","package":name,"version":version,"generation":reply["result"]["generation"]}),
        )
    }
}
