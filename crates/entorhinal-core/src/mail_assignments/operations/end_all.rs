use rusqlite::Transaction;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::{
    changed_since_review, deserialize_revision, invalid, lift_limit, remove, serialize_revision,
    valid_id, RegistryError, MAX_ASSIGNMENTS,
};

pub const END_ALL_OP: &str = "mail.end_all";

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AssignmentRevision {
    pub assignment_id: String,
    #[serde(
        serialize_with = "serialize_revision",
        deserialize_with = "deserialize_revision"
    )]
    pub revision: i64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EndAllLift {
    #[serde(
        serialize_with = "serialize_revision",
        deserialize_with = "deserialize_revision"
    )]
    pub expected_restriction_revision: i64,
}

pub(super) fn end_all(
    tx: &Transaction<'_>,
    agent: &str,
    assignments: &[AssignmentRevision],
    lift: Option<&EndAllLift>,
    now: i64,
) -> Result<Value, RegistryError> {
    if assignments.len() > MAX_ASSIGNMENTS as usize
        || assignments
            .iter()
            .any(|r| !valid_id(&r.assignment_id) || r.revision < 1)
        || assignments
            .windows(2)
            .any(|p| p[0].assignment_id >= p[1].assignment_id)
    {
        return Err(invalid("Invalid reviewed mail assignment list"));
    }
    super::super::snapshot::live_mail_agent_name(tx, agent)?;
    let current = tx
        .prepare("SELECT assignment_id, revision FROM mail_assignment WHERE agent_id=?1 ORDER BY assignment_id")?
        .query_map([agent], |row| {
            Ok(AssignmentRevision { assignment_id: row.get(0)?, revision: row.get(1)? })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    // Compare the entire set before changing anything: checking only the
    // named rows would miss an address given to this Fonso after review.
    if current != assignments || (current.is_empty() && lift.is_none()) {
        return Err(changed_since_review());
    }
    for row in assignments {
        remove(tx, &row.assignment_id, now)?;
    }
    let revision = match lift {
        Some(lift) => lift_limit(tx, agent, lift.expected_restriction_revision, now)?
            ["restriction_revision"]
            .clone(),
        None => json!(super::super::snapshot::restriction_revision(tx, agent)?.to_string()),
    };
    Ok(json!({"agent_id":agent,"assignments":assignments,"restriction_revision":revision}))
}
