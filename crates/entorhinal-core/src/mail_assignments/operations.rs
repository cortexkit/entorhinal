use rusqlite::{params, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::rules::{canonical_rule, wire_enum};
use super::{
    deserialize_revision, deserialize_unsigned_revision, invalid, parse_address, parse_rule,
    refusal, serialize_revision, MAX_ASSIGNMENTS,
};
use crate::mutations::{append, Action};
use crate::{JournalWriter, RegistryError, RegistryStore};

mod end_all;
pub use end_all::{AssignmentRevision, EndAllLift, END_ALL_OP};

pub(crate) const OPS: &[&str] = &[
    "mail.assign",
    "mail.move",
    "mail.edit",
    "mail.unassign",
    "mail.lift_limit",
    END_ALL_OP,
    "mail.activate",
    "mail.computer_ack",
];

// Providers combine these prior intervals with the current rule. Discarding the
// oldest intervals prevents messages older than the retained history from being accepted.
pub(super) const MAX_PRIOR_RULES: i64 = 999;

wire_enum!(MailSource { Gmail => "gmail", AppleMail => "apple_mail" });
wire_enum!(AssignmentState { Pending => "pending", Active => "active" });
wire_enum!(MailAckStatus { Confirmed => "confirmed", Waiting => "waiting" });
wire_enum!(MailAckReason { Restarting => "restarting", TooOld => "too_old", NotConfirmed => "not_confirmed" });

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AssignmentInput {
    pub assignment_id: String,
    pub agent_id: String,
    pub source: MailSource,
    pub module_id: String,
    pub computer_id: String,
    pub address_id: String,
    pub address: String,
    pub rule_json: String,
    pub state: AssignmentState,
    pub effective_ms: Option<i64>,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", deny_unknown_fields)]
pub enum MailMutation {
    #[serde(rename = "mail.assign")]
    Assign(AssignmentInput),
    #[serde(rename = "mail.move")]
    Move {
        #[serde(flatten)]
        assignment: AssignmentInput,
        expected_previous_agent_id: String,
        expected_previous_assignment_id: String,
        #[serde(
            serialize_with = "serialize_revision",
            deserialize_with = "deserialize_revision"
        )]
        expected_previous_revision: i64,
    },
    #[serde(rename = "mail.edit")]
    Edit {
        assignment_id: String,
        #[serde(
            serialize_with = "serialize_revision",
            deserialize_with = "deserialize_revision"
        )]
        expected_revision: i64,
        rule_json: String,
        now_ms: i64,
    },
    #[serde(rename = "mail.unassign")]
    Unassign {
        assignment_id: String,
        #[serde(
            serialize_with = "serialize_revision",
            deserialize_with = "deserialize_revision"
        )]
        expected_revision: i64,
        now_ms: i64,
    },
    #[serde(rename = "mail.lift_limit")]
    LiftLimit {
        agent_id: String,
        #[serde(
            serialize_with = "serialize_revision",
            deserialize_with = "deserialize_unsigned_revision"
        )]
        expected_restriction_revision: i64,
        now_ms: i64,
    },
    #[serde(rename = "mail.end_all")]
    EndAll {
        agent_id: String,
        assignments: Vec<AssignmentRevision>,
        #[serde(deserialize_with = "Deserialize::deserialize")]
        lift: Option<EndAllLift>,
        now_ms: i64,
    },
    #[serde(rename = "mail.activate")]
    Activate {
        assignment_id: String,
        #[serde(
            serialize_with = "serialize_revision",
            deserialize_with = "deserialize_revision"
        )]
        expected_revision: i64,
        effective_ms: i64,
    },
    #[serde(rename = "mail.computer_ack")]
    ComputerAck {
        agent_id: String,
        computer_id: String,
        #[serde(
            serialize_with = "serialize_revision",
            deserialize_with = "deserialize_revision"
        )]
        restriction_revision: i64,
        status: MailAckStatus,
        reason: Option<MailAckReason>,
        module_id: Option<String>,
        provider_set_json: String,
        updated_at_ms: i64,
    },
}

pub fn new_mail_assignment_id() -> Result<String, RegistryError> {
    let mut random = [0; 16];
    getrandom::getrandom(&mut random)
        .map_err(|error| RegistryError::Database(error.to_string()))?;
    Ok(random.iter().map(|b| format!("{b:02x}")).collect())
}

impl RegistryStore {
    pub fn apply_mail_mutation(
        &self,
        change: MailMutation,
        actor: &str,
    ) -> Result<Vec<u8>, RegistryError> {
        self.with_principal("entorhinal")
            .apply_mail_mutation(change, actor)
    }
}

impl JournalWriter<'_> {
    /// Commits a reviewed change. Provider discovery and operator admission are
    /// performed by the caller; ownership and revision are checked under the writer lock.
    pub fn apply_mail_mutation(
        &self,
        change: MailMutation,
        actor: &str,
    ) -> Result<Vec<u8>, RegistryError> {
        self.apply_reviewed_mail_mutation(change, actor, None, None, &[])
    }

    /// Commits the local reply and consumes the review in the same transaction
    /// as the mail change, so a lost response cannot repeat it. The optional
    /// generation is local to the review and is not included in the shared entry.
    pub fn apply_reviewed_mail_mutation(
        &self,
        mut change: MailMutation,
        actor: &str,
        receipt: Option<&super::MailCommitReceipt>,
        expected_mail_generation: Option<i64>,
        history: &[super::history::Report],
    ) -> Result<Vec<u8>, RegistryError> {
        change.normalize()?;
        let op = change.op();
        self.mutation(op, None, |tx| {
            if let Some(receipt) = receipt {
                super::complete_review(tx, receipt)?;
                super::history::enqueue(tx, history)?;
            }
            // Report assignments that still block a lift before testing for
            // assignments that came and went. A mismatch rolls back both writes.
            let value = change.apply(tx)?;
            if let Some(expected) = expected_mail_generation {
                if super::snapshot::current_mail_change_generation(tx)? != expected {
                    return Err(changed_since_review());
                }
            }
            let payload = json!({"entry":change});
            let seq = append(tx, op, &payload, actor, None, change.time(), self.principal)?;
            Ok(Action {
                changed: true,
                seq: Some(seq),
                value,
                payload,
            })
        })
    }
}

impl MailMutation {
    pub fn op(&self) -> &'static str {
        match self {
            Self::Assign(_) => "mail.assign",
            Self::Move { .. } => "mail.move",
            Self::Edit { .. } => "mail.edit",
            Self::Unassign { .. } => "mail.unassign",
            Self::LiftLimit { .. } => "mail.lift_limit",
            Self::EndAll { .. } => END_ALL_OP,
            Self::Activate { .. } => "mail.activate",
            Self::ComputerAck { .. } => "mail.computer_ack",
        }
    }

    pub(crate) fn time(&self) -> i64 {
        match self {
            Self::Assign(a) | Self::Move { assignment: a, .. } => a.updated_at_ms,
            Self::Edit { now_ms, .. }
            | Self::Unassign { now_ms, .. }
            | Self::LiftLimit { now_ms, .. }
            | Self::EndAll { now_ms, .. } => *now_ms,
            Self::Activate { effective_ms, .. } => *effective_ms,
            Self::ComputerAck { updated_at_ms, .. } => *updated_at_ms,
        }
    }

    pub(crate) fn check_author(&self, author: &str) -> rusqlite::Result<()> {
        if matches!(self, Self::ComputerAck { computer_id, .. } if computer_id != author) {
            return Err(sql_error(invalid(
                "Mail confirmation is for another computer",
            )));
        }
        Ok(())
    }

    fn normalize(&mut self) -> Result<(), RegistryError> {
        match self {
            Self::Assign(a) | Self::Move { assignment: a, .. } => {
                parse_address(&a.address, "address")?;
                a.rule_json = canonical_rule(&parse_rule(&a.rule_json)?);
            }
            Self::Edit { rule_json, .. } => *rule_json = canonical_rule(&parse_rule(rule_json)?),
            Self::ComputerAck {
                provider_set_json, ..
            } => {
                *provider_set_json = canonical_providers(provider_set_json)?;
            }
            _ => {}
        }
        Ok(())
    }

    fn apply(&self, tx: &Transaction<'_>) -> Result<Value, RegistryError> {
        match self {
            Self::Assign(next) => {
                check_assignment(tx, next)?;
                if let Some(owner) = owner(tx, next)? {
                    return Err(refusal(
                        "address_taken",
                        "The address already has an owner",
                        Some(owner.detail()),
                    ));
                }
                insert_assignment(tx, next)?;
                Ok(json!({"assignment_id":next.assignment_id,"revision":"1"}))
            }
            Self::Move {
                assignment,
                expected_previous_agent_id,
                expected_previous_assignment_id,
                expected_previous_revision,
            } => {
                let prev = owner(tx, assignment)?.ok_or_else(changed_since_review)?;
                if &prev.agent_id != expected_previous_agent_id
                    || &prev.assignment_id != expected_previous_assignment_id
                    || prev.revision != *expected_previous_revision
                    || prev.agent_id == assignment.agent_id
                {
                    return Err(changed_since_review());
                }
                check_assignment(tx, assignment)?;
                remove(tx, &prev.assignment_id, assignment.updated_at_ms)?;
                insert_assignment(tx, assignment)?;
                Ok(json!({"assignment_id":assignment.assignment_id,"revision":"1"}))
            }
            Self::Edit {
                assignment_id,
                expected_revision,
                rule_json,
                now_ms,
            } => edit(tx, assignment_id, *expected_revision, rule_json, *now_ms),
            Self::Unassign {
                assignment_id,
                expected_revision,
                now_ms,
            } => {
                expected(tx, assignment_id, *expected_revision)?;
                remove(tx, assignment_id, *now_ms)?;
                Ok(json!({"assignment_id":assignment_id}))
            }
            Self::LiftLimit {
                agent_id,
                expected_restriction_revision,
                now_ms,
            } => lift_limit(tx, agent_id, *expected_restriction_revision, *now_ms),
            Self::EndAll {
                agent_id,
                assignments,
                lift,
                now_ms,
            } => end_all::end_all(tx, agent_id, assignments, lift.as_ref(), *now_ms),
            Self::Activate {
                assignment_id,
                expected_revision,
                effective_ms,
            } => {
                if expected(tx, assignment_id, *expected_revision)?.1.is_some() {
                    return Err(changed_since_review());
                }
                tx.execute(
                    "UPDATE mail_assignment SET state='active',effective_ms=?2,updated_at_ms=?2 WHERE assignment_id=?1",
                    params![assignment_id, effective_ms],
                )?;
                Ok(json!({"assignment_id":assignment_id,"revision":expected_revision.to_string()}))
            }
            Self::ComputerAck {
                agent_id,
                computer_id,
                restriction_revision,
                status,
                reason,
                module_id,
                provider_set_json,
                updated_at_ms,
            } => {
                if (*status == MailAckStatus::Waiting) != reason.is_some()
                    || (*status == MailAckStatus::Confirmed && module_id.is_some())
                {
                    return Err(invalid("Inconsistent mail confirmation status"));
                }
                let current = super::snapshot::restriction_revision(tx, agent_id)?;
                if *restriction_revision < 1 || *restriction_revision > current {
                    return Err(changed_since_review());
                }
                let providers = canonical_providers(provider_set_json)?;
                let changed = tx.execute(
                    "INSERT INTO mail_computer_ack VALUES(?1,?2,?3,?4,?5,?6,?7,?8)
                     ON CONFLICT(agent_id,computer_id) DO UPDATE SET
                        restriction_revision=excluded.restriction_revision,status=excluded.status,
                        reason=excluded.reason,module_id=excluded.module_id,
                        provider_set_json=excluded.provider_set_json,updated_at_ms=excluded.updated_at_ms
                     WHERE excluded.restriction_revision>=restriction_revision",
                    params![agent_id,computer_id,restriction_revision,status.as_str(),reason.map(MailAckReason::as_str),module_id,providers,updated_at_ms],
                )?;
                if changed == 0 {
                    return Err(changed_since_review());
                }
                Ok(json!({"restriction_revision":restriction_revision.to_string()}))
            }
        }
    }

    pub(crate) fn restore(&self, tx: &Transaction<'_>) -> rusqlite::Result<()> {
        self.apply(tx).map(|_| ()).map_err(sql_error)
    }
}

pub(crate) fn replay(tx: &Transaction<'_>, value: Value) -> rusqlite::Result<()> {
    let command = value.get("entry").cloned().unwrap_or(value);
    let change: MailMutation =
        serde_json::from_value(command).map_err(crate::shared_entry::decode_error)?;
    change.restore(tx)
}

pub(super) fn sql_error(error: RegistryError) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(error))
}

fn changed_since_review() -> RegistryError {
    refusal("changed_since_review", "The mail state has changed", None)
}

fn too_many_assignments() -> RegistryError {
    refusal(
        "too_many",
        "A Fonso can have at most 32 mail assignments",
        None,
    )
}

pub(super) fn valid_id(id: &str) -> bool {
    entorhinal_catalog::is_hex(id, 32)
}

fn check_assignment(tx: &Transaction<'_>, a: &AssignmentInput) -> Result<(), RegistryError> {
    if !valid_id(&a.assignment_id)
        || a.address_id.is_empty()
        || a.module_id.is_empty()
        || a.computer_id.is_empty()
        || (a.state == AssignmentState::Active) != a.effective_ms.is_some()
    {
        return Err(invalid("Invalid mail assignment identity or state"));
    }
    super::snapshot::live_mail_agent_name(tx, &a.agent_id)?;
    let used = tx
        .prepare(
            "SELECT 1 FROM mail_assignment WHERE assignment_id=?1
         UNION ALL SELECT 1 FROM mail_assignment_tombstone WHERE assignment_id=?1",
        )?
        .exists([&a.assignment_id])?;
    if used {
        return Err(changed_since_review());
    }
    if tx.query_row(
        "SELECT count(*) FROM mail_assignment WHERE agent_id=?1",
        [&a.agent_id],
        |r| r.get::<_, i64>(0),
    )? >= MAX_ASSIGNMENTS
    {
        return Err(too_many_assignments());
    }
    Ok(())
}

struct Owner {
    agent_id: String,
    assignment_id: String,
    revision: i64,
}

impl Owner {
    fn detail(&self) -> Value {
        json!({"agent_id":self.agent_id,"assignment_id":self.assignment_id,"revision":self.revision.to_string()})
    }
}

fn owner(tx: &Transaction<'_>, a: &AssignmentInput) -> rusqlite::Result<Option<Owner>> {
    tx.query_row(
        "SELECT agent_id,assignment_id,revision FROM mail_assignment
         WHERE computer_id=?1 AND source=?2 AND address_id=?3",
        params![a.computer_id, a.source.as_str(), a.address_id],
        |r| {
            Ok(Owner {
                agent_id: r.get(0)?,
                assignment_id: r.get(1)?,
                revision: r.get(2)?,
            })
        },
    )
    .optional()
}

fn insert_assignment(tx: &Transaction<'_>, a: &AssignmentInput) -> Result<(), RegistryError> {
    parse_address(&a.address, "address")?;
    let rule = canonical_rule(&parse_rule(&a.rule_json)?);
    let lifted_revision = tx.query_row(
        "SELECT restriction_revision FROM mail_restriction WHERE agent_id=?1 AND broad_access_restricted=0",
        [&a.agent_id],
        |row| row.get::<_, i64>(0),
    ).optional()?;
    if lifted_revision.is_some_and(|rev| rev == i64::MAX || a.state != AssignmentState::Pending) {
        return Err(changed_since_review());
    }
    tx.execute(
        "INSERT INTO mail_restriction VALUES(?1,1,1,?2)
         ON CONFLICT(agent_id) DO UPDATE SET
             restriction_revision=restriction_revision+1,
             broad_access_restricted=1,
             updated_at_ms=excluded.updated_at_ms
         WHERE broad_access_restricted=0",
        params![a.agent_id, a.updated_at_ms],
    )?;
    tx.execute(
        "INSERT INTO mail_assignment VALUES(?1,?2,1,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
        params![
            a.assignment_id,
            a.agent_id,
            a.source.as_str(),
            a.module_id,
            a.computer_id,
            a.address_id,
            a.address,
            rule,
            a.state.as_str(),
            a.effective_ms,
            a.updated_at_ms
        ],
    )?;
    Ok(())
}

fn lift_limit(
    tx: &Transaction<'_>,
    agent_id: &str,
    expected: i64,
    now: i64,
) -> Result<Value, RegistryError> {
    super::snapshot::live_mail_agent_name(tx, agent_id)?;
    let revision: i64 = tx.query_row(
        "SELECT restriction_revision FROM mail_restriction WHERE agent_id=?1 AND broad_access_restricted=1",
        [agent_id],
        |row| row.get(0),
    ).optional()?.ok_or_else(super::not_restricted)?;
    let mut statement = tx.prepare(
        "SELECT DISTINCT address FROM mail_assignment WHERE agent_id=?1 ORDER BY address",
    )?;
    let addresses = statement
        .query_map([agent_id], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if !addresses.is_empty() {
        return Err(super::assignments_present(addresses));
    }
    if revision != expected {
        return Err(changed_since_review());
    }
    let next = revision.checked_add(1).ok_or_else(changed_since_review)?;
    tx.execute(
        "UPDATE mail_restriction SET broad_access_restricted=0,restriction_revision=?2,updated_at_ms=?3 WHERE agent_id=?1",
        params![agent_id, next, now],
    )?;
    Ok(json!({"agent_id":agent_id,"restriction_revision":next.to_string()}))
}

fn expected(
    tx: &Transaction<'_>,
    id: &str,
    rev: i64,
) -> Result<(String, Option<i64>), RegistryError> {
    tx.query_row(
        "SELECT rule_json,effective_ms FROM mail_assignment WHERE assignment_id=?1 AND revision=?2",
        params![id, rev],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .optional()?
    .ok_or_else(changed_since_review)
}

fn edit(
    tx: &Transaction<'_>,
    id: &str,
    rev: i64,
    rule_json: &str,
    now: i64,
) -> Result<Value, RegistryError> {
    let rule = canonical_rule(&parse_rule(rule_json)?);
    let (old_rule, effective) = expected(tx, id, rev)?;
    let revision = rev
        .checked_add(1)
        .ok_or_else(|| invalid("Mail assignment revision exhausted"))?;
    let new_effective = effective.map(|old| now.max(old));
    if let Some(old) = effective.filter(|&old| now > old) {
        tx.execute(
            "INSERT INTO mail_assignment_history VALUES(?1,?2,?3,?4,?5)",
            params![id, rev, old_rule, old, now],
        )?;
        tx.execute(
            "DELETE FROM mail_assignment_history WHERE assignment_id=?1 AND revision <= (
                SELECT revision FROM mail_assignment_history WHERE assignment_id=?1
                ORDER BY revision DESC LIMIT 1 OFFSET ?2)",
            params![id, MAX_PRIOR_RULES],
        )?;
    }
    tx.execute(
        "UPDATE mail_assignment SET revision=?2,rule_json=?3,effective_ms=?4,updated_at_ms=?5 WHERE assignment_id=?1",
        params![id, revision, rule, new_effective, now],
    )?;
    Ok(json!({"assignment_id":id,"revision":revision.to_string()}))
}

fn remove(tx: &Transaction<'_>, id: &str, now: i64) -> rusqlite::Result<()> {
    tx.execute(
        "DELETE FROM mail_assignment_history WHERE assignment_id=?1",
        [id],
    )?;
    tx.execute("DELETE FROM mail_assignment WHERE assignment_id=?1", [id])?;
    tx.execute(
        "INSERT INTO mail_assignment_tombstone VALUES(?1,?2)",
        params![id, now],
    )?;
    Ok(())
}

pub(super) fn canonical_providers(raw: &str) -> Result<String, RegistryError> {
    let mut ids: Vec<String> =
        serde_json::from_str(raw).map_err(|_| invalid("Invalid mail provider set"))?;
    if ids.iter().any(String::is_empty) {
        return Err(invalid("Empty mail provider module ID"));
    }
    ids.sort_unstable();
    ids.dedup();
    Ok(serde_json::to_string(&ids).expect("provider set serializes"))
}
