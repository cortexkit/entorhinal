use std::collections::{BTreeMap, BTreeSet};

use entorhinal_core::{
    mail_assignments::{
        self as core, ChangeKind, MailAckReason, MailAssignment, MailAssignmentsForAgent,
        MailComputerAck, MailLocalProviderAck, MailReview, MailSource, RuleChange,
    },
    RegistryStore,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::time::{timeout_at, Instant};

use super::{
    changed, decode, hub_not_ready,
    operator::Operator,
    provider_client::{self, Address, Availability, Providers},
    revision, validate_id,
};
use crate::{encode_result, HandlerError, ProjectsHandler};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Target {
    pub source: MailSource,
    pub module_id: String,
    pub computer_id: String,
    pub address_id: String,
    pub rule: Value,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(super) enum Change {
    Assign(Target),
    Move {
        #[serde(flatten)]
        target: Target,
        assignment_id: String,
        expected_revision: String,
        expected_owner: String,
    },
    Edit {
        assignment_id: String,
        expected_revision: String,
        rule: Value,
    },
    Unassign {
        assignment_id: String,
        expected_revision: String,
    },
    #[serde(rename = "lift_limit")]
    LiftLimit,
    EndAll {
        lift_limit: bool,
    },
}

impl Change {
    pub(super) fn kind(&self) -> ChangeKind {
        match self {
            Self::Assign(_) => ChangeKind::Assign,
            Self::Move { .. } => ChangeKind::Move,
            Self::Edit { .. } => ChangeKind::Edit,
            Self::Unassign { .. } => ChangeKind::Unassign,
            Self::LiftLimit => ChangeKind::LiftLimit,
            Self::EndAll { .. } => ChangeKind::EndAll,
        }
    }

    pub(super) fn lifts_limit(&self) -> bool {
        matches!(self, Self::LiftLimit | Self::EndAll { lift_limit: true })
    }

    pub(super) fn target(&self) -> Option<&Target> {
        match self {
            Self::Assign(target) | Self::Move { target, .. } => Some(target),
            _ => None,
        }
    }

    fn normalize(&mut self) -> Result<(), HandlerError> {
        let rule = match self {
            Self::Assign(target) => {
                validate_id(&target.module_id)?;
                validate_id(&target.computer_id)?;
                validate_id(&target.address_id)?;
                &mut target.rule
            }
            Self::Move {
                target,
                assignment_id,
                expected_revision,
                expected_owner,
            } => {
                validate_id(&target.module_id)?;
                validate_id(&target.computer_id)?;
                validate_id(&target.address_id)?;
                validate_id(assignment_id)?;
                revision(expected_revision)?;
                validate_id(expected_owner)?;
                &mut target.rule
            }
            Self::Edit {
                assignment_id,
                expected_revision,
                rule,
            } => {
                validate_id(assignment_id)?;
                revision(expected_revision)?;
                rule
            }
            Self::Unassign {
                assignment_id,
                expected_revision,
            } => {
                validate_id(assignment_id)?;
                revision(expected_revision)?;
                return Ok(());
            }
            Self::LiftLimit | Self::EndAll { .. } => return Ok(()),
        };
        *rule = json!(core::parse_rule(&rule.to_string())?);
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Prepare {
    agent_id: String,
    change: Change,
}

#[derive(Debug)]
pub(super) struct StoreReview {
    pub agent_name: String,
    pub rows: MailAssignmentsForAgent,
    pub previous: Option<MailAssignment>,
    pub local_acks: Vec<MailLocalProviderAck>,
    pub mail_generation: Option<i64>,
}

impl StoreReview {
    pub(super) fn fingerprint(&self) -> Value {
        // A re-acknowledgement of an unchanged revision doesn't change what
        // was reviewed. A different provider set or enforced revision does.
        let local = self
            .local_acks
            .iter()
            .map(|ack| json!([ack.module_id, ack.restriction_revision]))
            .collect::<Vec<_>>();
        let mut value = json!({"agent":self.rows,"agent_name":self.agent_name,"previous":self.previous,"local_acks":local});
        if let Some(generation) = self.mail_generation {
            value["mail_generation"] = json!(generation);
        }
        value
    }

    pub(super) fn restriction(&self) -> &str {
        self.rows
            .restriction
            .as_ref()
            .map_or("0", |row| row.restriction_revision.as_str())
    }

    pub(super) fn restricted(&self) -> bool {
        self.rows
            .restriction
            .as_ref()
            .is_some_and(|row| row.broad_access_restricted)
    }

    pub(super) fn next_restriction_revision(&self) -> Result<i64, HandlerError> {
        if self.rows.restriction.is_none() {
            return Ok(1);
        }
        revision(self.restriction())?
            .checked_add(1)
            .ok_or_else(changed)
    }

    fn rule_change(&self, change: &Change) -> Result<RuleChange, HandlerError> {
        Ok(match (change, &self.previous) {
            (
                Change::Edit { rule, .. }
                | Change::Move {
                    target: Target { rule, .. },
                    ..
                },
                Some(old),
            ) => core::compare_rules(&old.rule, &core::parse_rule(&rule.to_string())?),
            _ => RuleChange::None,
        })
    }
}

fn previous(row: &MailAssignment) -> Value {
    json!({"agent_id":row.agent_id,"assignment_id":row.assignment_id,"revision":row.revision})
}

pub(super) fn inspect_store(
    store: &RegistryStore,
    agent: &str,
    change: &Change,
) -> Result<StoreReview, HandlerError> {
    for _ in 0..3 {
        let generation = store.generation()?;
        let result = read_store(store, agent, change);
        if generation == store.generation()? {
            return result;
        }
    }
    Err(hub_not_ready())
}

fn read_store(
    store: &RegistryStore,
    agent: &str,
    change: &Change,
) -> Result<StoreReview, HandlerError> {
    let agent_name = store.live_mail_agent_name(agent)?;
    let rows = store.mail_assignments_for_agent(agent)?;
    let old = match change {
        Change::Assign(target) => {
            if let Some(owner) = store.mail_address_assignment(
                &target.computer_id,
                target.source,
                &target.address_id,
            )? {
                return Err(HandlerError {
                    code: "address_taken".into(),
                    message: "This address is already assigned".into(),
                    detail: Some(previous(&owner)),
                });
            }
            None
        }
        Change::Move {
            target,
            assignment_id,
            expected_revision,
            expected_owner,
        } => {
            let owner = store
                .mail_address_assignment(&target.computer_id, target.source, &target.address_id)?
                .filter(|row| row.agent_id != agent)
                .ok_or_else(changed)?;
            if &owner.agent_id != expected_owner
                || &owner.assignment_id != assignment_id
                || &owner.revision != expected_revision
            {
                return Err(changed());
            }
            Some(owner)
        }
        Change::Edit {
            assignment_id,
            expected_revision,
            ..
        }
        | Change::Unassign {
            assignment_id,
            expected_revision,
        } => Some(
            rows.assignments
                .iter()
                .find(|row| {
                    &row.assignment_id == assignment_id && &row.revision == expected_revision
                })
                .cloned()
                .ok_or_else(changed)?,
        ),
        Change::LiftLimit | Change::EndAll { lift_limit: true } => {
            if !rows
                .restriction
                .as_ref()
                .is_some_and(|row| row.broad_access_restricted)
            {
                return Err(core::not_restricted().into());
            }
            if matches!(change, Change::LiftLimit) && !rows.assignments.is_empty() {
                let addresses = rows
                    .assignments
                    .iter()
                    .map(|row| row.address.clone())
                    .collect::<BTreeSet<_>>();
                return Err(core::assignments_present(addresses.into_iter().collect()).into());
            }
            None
        }
        Change::EndAll { lift_limit: false } => {
            if rows.assignments.is_empty() {
                return Err(changed());
            }
            None
        }
    };
    if change.target().is_some() && rows.assignments.len() >= core::MAX_ASSIGNMENTS as usize {
        return Err(HandlerError::new(
            "too_many",
            "This Fonso already has 32 mail assignments",
        ));
    }
    let local_acks = store.list_mail_local_provider_acks(agent)?;
    let mail_generation = if matches!(change, Change::LiftLimit | Change::EndAll { .. }) {
        Some(store.mail_change_generation()?)
    } else {
        None
    };
    Ok(StoreReview {
        agent_name,
        rows,
        previous: old,
        local_acks,
        mail_generation,
    })
}

pub(super) fn waiting(computer: &str, rev: &str, acks: &[MailComputerAck]) -> Value {
    let ack = acks
        .iter()
        .find(|ack| ack.computer_id == computer && ack.restriction_revision == rev);
    let mut value = json!({"computer_id":computer,"reason":ack.and_then(|ack| ack.reason).unwrap_or(MailAckReason::NotConfirmed)});
    if let Some(module) = ack.and_then(|ack| ack.module_id.as_deref()) {
        value["module_id"] = json!(module);
    }
    value
}

#[derive(Debug, Serialize)]
pub(super) struct LiveReview {
    pub members: Vec<(String, u64)>,
    pub providers: Providers,
    limits: BTreeMap<String, MailSource>,
    pub address: Option<Address>,
}

impl ProjectsHandler {
    pub(super) async fn mail_members(
        &self,
        deadline: Instant,
    ) -> Result<Vec<(String, u64)>, HandlerError> {
        let log = self.hub_shared_log.lock().unwrap().clone();
        match log {
            Some(log) => log
                .mail_members(log.applied(deadline).await?)
                .ok_or_else(hub_not_ready),
            None => Ok(vec![(self.mail_box()?, 0)]),
        }
    }

    pub(super) async fn mail_live_review(
        &self,
        change: &Change,
        reviewed: &StoreReview,
        local: &str,
        phone: bool,
        deadline: Instant,
    ) -> Result<LiveReview, HandlerError> {
        // A phone can take away access through any current replica. The
        // source need not be reachable to remove or narrow a grant.
        if matches!(
            change,
            Change::Unassign { .. } | Change::EndAll { lift_limit: false }
        ) || (phone
            && matches!(change, Change::Edit { .. })
            && reviewed.rule_change(change)? == RuleChange::Narrower)
        {
            return Ok(LiveReview {
                members: self.mail_members(deadline).await?,
                providers: Providers::new(),
                limits: BTreeMap::new(),
                address: None,
            });
        }
        let selected = change.target().map(|target| {
            (
                target.computer_id.as_str(),
                target.source,
                target.module_id.as_str(),
                target.address_id.as_str(),
            )
        });
        let selected = if matches!(change, Change::Edit { .. }) {
            reviewed.previous.as_ref().map(|row| {
                (
                    row.computer_id.as_str(),
                    row.source,
                    row.module_id.as_str(),
                    row.address_id.as_str(),
                )
            })
        } else {
            selected
        };
        if let Some((computer, ..)) = selected {
            require_local(computer, local)?;
        }
        let members = self.mail_members(deadline).await?;
        let providers = self.mail_providers(deadline).await?;
        if let Some((module, _)) = providers
            .iter()
            .find(|(_, status)| **status == Availability::TooOld)
        {
            return Err(provider_client::too_old(local, module));
        }
        if change.lifts_limit() {
            return Ok(LiveReview {
                members,
                providers,
                limits: BTreeMap::new(),
                address: None,
            });
        }
        let mut limits = BTreeMap::new();
        let mut address = None;
        for (module, status) in &providers {
            let is_selected = selected.is_some_and(|(_, _, id, _)| id == module);
            let known = provider_client::known_source(module);
            let from_source = if status.ready() && (is_selected || known.is_none()) {
                Some(
                    timeout_at(deadline, self.mail.client.source_addresses(module))
                        .await
                        .map_err(|_| provider_client::source_unavailable())??,
                )
            } else {
                None
            };
            if let Some(source) = from_source.as_ref().map(|rows| rows.source).or(known) {
                limits.insert(module.clone(), source);
            }
            if is_selected {
                let (_, source, _, id) = selected.expect("selected module");
                let rows = from_source
                    .filter(|rows| rows.source == source)
                    .ok_or_else(provider_client::source_unavailable)?;
                let mut matching = rows
                    .addresses
                    .into_iter()
                    .filter(|row| row.address_id == id);
                let found = matching
                    .next()
                    .ok_or_else(provider_client::source_unavailable)?;
                if matching.next().is_some() {
                    return Err(provider_client::source_unavailable());
                }
                if !found.can_assign {
                    return Err(HandlerError {
                        detail: Some(
                            json!({"reason":found.reason.as_deref().unwrap_or("not_readable")}),
                        ),
                        ..provider_client::source_unavailable()
                    });
                }
                core::parse_address(&found.address, "address")?;
                if matches!(change, Change::Edit { .. })
                    && reviewed
                        .previous
                        .as_ref()
                        .is_some_and(|old| old.address != found.address)
                {
                    return Err(changed());
                }
                address = Some(found);
            }
        }
        if selected.is_some() && address.is_none() {
            return Err(provider_client::source_unavailable());
        }
        Ok(LiveReview {
            members,
            providers,
            limits,
            address,
        })
    }

    pub(super) async fn mail_check_fleet(
        &self,
        change: &Change,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let log = self.hub_shared_log.lock().unwrap().clone();
        if let Some(log) = log {
            log.catch_up(deadline).await?;
            if matches!(change, Change::EndAll { .. }) {
                log.require_capability_for_write(core::END_ALL_OP, deadline)
                    .await?;
            }
            log.require_capability_for_write(core::SHARED_OP, deadline)
                .await?;
        } else if self.hub_backend_selected()
            || self
                .mail_sql()
                .run(deadline, super::PREPARE, |s| {
                    Ok(s.identity_log_status()?.state != "disabled")
                })
                .await?
        {
            return Err(hub_not_ready());
        }
        Ok(())
    }

    pub(super) async fn mail_prepare(
        &self,
        params: Value,
        operator: Operator<'_>,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let caller_app = operator.key();
        let mut request: Prepare = decode(params.clone())?;
        let known = json!(request.change);
        if params["change"]
            .as_object()
            .is_some_and(|fields| fields.keys().any(|key| known.get(key).is_none()))
        {
            return Err(HandlerError::new(
                "invalid_params",
                "Unknown or missing mail change field",
            ));
        }
        validate_id(&request.agent_id)?;
        request.change.normalize()?;
        let local = self.mail_box()?;
        if let Some(target) = request.change.target() {
            require_local(&target.computer_id, &local)?;
        }
        self.mail_check_fleet(&request.change, deadline).await?;
        let agent = request.agent_id.clone();
        let change = request.change.clone();
        let sql = self.mail_sql();
        let inspected = sql
            .run(deadline, super::PREPARE, move |store| {
                inspect_store(store, &agent, &change)
            })
            .await?;
        let live = self
            .mail_live_review(
                &request.change,
                &inspected,
                &local,
                operator.is_phone(),
                deadline,
            )
            .await?;
        let change_kind = request.change.kind();
        let rule_change = inspected.rule_change(&request.change)?;
        let needs_presence = request.change.lifts_limit()
            || core::needs_presence(change_kind, rule_change, !inspected.restricted());
        let now = (self.clock)();
        let review_id = self.mail_id()?;
        let expires_at_ms = now + core::MAIL_REVIEW_TTL_MS;
        let snapshot = json!({"store":inspected.fingerprint(),"live":live});
        let mut digest_input = json!({
            "review_id":review_id,"agent_id":request.agent_id,"change":request.change,
            "caller_app":caller_app,"expires_at_ms":expires_at_ms,
            "snapshot":snapshot,"needs_presence":needs_presence,"rule_change":rule_change,
        });
        digest_input.sort_all_objects();
        let digest = format!("{:x}", Sha256::digest(digest_input.to_string()));
        let review = MailReview {
            review_id: review_id.clone(),
            digest: digest.clone(),
            caller_app,
            agent_id: request.agent_id.clone(),
            change_kind,
            change_json: json!(request.change).to_string(),
            snapshot_json: snapshot.to_string(),
            needs_presence,
            rule_change,
            created_at_ms: now,
            expires_at_ms,
            consumed_request_id: None,
        };
        let limits_now = live
            .limits
            .iter()
            .filter(|_| !inspected.restricted())
            .map(|(module, source)| json!({"source":source,"module_id":module,"computer_id":local}))
            .collect::<Vec<_>>();
        let next;
        let rev = if request.change.lifts_limit()
            || (request.change.target().is_some() && !inspected.restricted())
        {
            next = inspected.next_restriction_revision()?.to_string();
            &next
        } else {
            inspected.restriction()
        };
        let waiting = live
            .members
            .iter()
            .filter_map(|(computer, episode)| {
                if matches!(
                    request.change,
                    Change::Unassign { .. } | Change::EndAll { lift_limit: false }
                ) || super::sync::all_computers_confirmed(
                    &[(computer.clone(), *episode)],
                    &inspected.rows.computer_acks,
                    rev,
                ) {
                    return None;
                }
                let mut item = waiting(computer, rev, &inspected.rows.computer_acks);
                if computer == &local {
                    if let Some((module, availability)) =
                        live.providers.iter().find(|(_, state)| !state.ready())
                    {
                        item["reason"] = json!(provider_client::waiting_reason(availability));
                        item["module_id"] = json!(module);
                    }
                }
                Some(item)
            })
            .collect::<Vec<_>>();
        let mut reply = json!({
            "review_id":review_id,"digest":digest,"expires_at_ms":expires_at_ms,"agent_id":request.agent_id,
            "change":request.change,"change_kind":change_kind,"rule_change":rule_change,
            "needs_presence":needs_presence,"limits_now":limits_now,"waiting":waiting,
        });
        if let Some(address) = live.address.as_ref() {
            reply["address"] = json!(address.address);
        } else if matches!(request.change, Change::Edit { .. }) {
            reply["address"] = json!(inspected.previous.as_ref().ok_or_else(changed)?.address);
        }
        if change_kind == ChangeKind::Move {
            reply["previous"] = previous(inspected.previous.as_ref().ok_or_else(changed)?);
        }
        if let Change::EndAll { lift_limit } = request.change {
            reply["assignments"] = super::end_all::reviewed_assignments(&inspected);
            reply["limit"] = super::end_all::resulting_limit(&inspected, &live, lift_limit)?;
        }
        sql.run(deadline, super::PREPARE, move |store| {
            let checked =
                inspect_store(store, &request.agent_id, &request.change).map_err(|_| changed())?;
            if checked.fingerprint() != snapshot["store"] {
                return Err(changed());
            }
            store.prune_expired_mail_reviews(now)?;
            store.save_mail_review(&review)?;
            encode_result(reply)
        })
        .await
    }
}

fn require_local(computer: &str, local: &str) -> Result<(), HandlerError> {
    if computer != local {
        return Err(HandlerError {
            code: "computer_unreachable".into(),
            message: "That mail source is on another computer".into(),
            detail: Some(json!({"computer_id":computer})),
        });
    }
    Ok(())
}
