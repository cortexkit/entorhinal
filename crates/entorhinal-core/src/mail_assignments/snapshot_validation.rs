use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{Connection, Transaction};
use serde_json::Value;

use super::operations::{canonical_providers, sql_error, valid_id, MAX_PRIOR_RULES};
use super::rules::canonical_rule;
use super::{invalid, parse_address, parse_rule, MAX_ASSIGNMENTS};
use crate::shared_entry::{ProjectEntry, SharedRow, SharedState};

pub(crate) fn validate_snapshot_row(table: &str, row: &SharedRow) -> rusqlite::Result<()> {
    let bad_row = || sql_error(invalid(format!("Invalid {table} snapshot row")));
    let text = |key| row.get(key).and_then(Value::as_str).ok_or_else(bad_row);
    let number = |key| row.get(key).and_then(Value::as_i64).ok_or_else(bad_row);
    let rule = || {
        let json = text("rule_json")?;
        if canonical_rule(&parse_rule(json).map_err(sql_error)?) != json {
            return Err(bad_row());
        }
        Ok(())
    };
    match table {
        "mail_assignment" => {
            rule()?;
            parse_address(text("address")?, "address").map_err(sql_error)?;
            if !valid_id(text("assignment_id")?)
                || number("revision")? < 1
                || ["address_id", "module_id", "computer_id"]
                    .iter()
                    .any(|key| {
                        row.get(*key)
                            .and_then(Value::as_str)
                            .is_none_or(str::is_empty)
                    })
                || !matches!(text("source")?, "gmail" | "apple_mail")
                || !matches!(
                    (text("state")?, &row["effective_ms"]),
                    ("pending", Value::Null) | ("active", Value::Number(_))
                )
            {
                return Err(bad_row());
            }
            if row["effective_ms"].is_number() {
                number("effective_ms")?;
            }
            number("updated_at_ms")?;
        }
        "mail_assignment_history" => {
            rule()?;
            if !valid_id(text("assignment_id")?)
                || number("revision")? < 1
                || number("until_ms")? <= number("effective_ms")?
            {
                return Err(bad_row());
            }
        }
        "mail_assignment_tombstone" => {
            if !valid_id(text("assignment_id")?) {
                return Err(bad_row());
            }
            number("removed_at_ms")?;
        }
        "mail_restriction" => {
            if number("restriction_revision")? < 1
                || !matches!(number("broad_access_restricted")?, 0 | 1)
            {
                return Err(bad_row());
            }
            number("updated_at_ms")?;
        }
        "mail_computer_ack" => {
            let providers = text("provider_set_json")?;
            if text("computer_id")?.is_empty()
                || number("restriction_revision")? < 1
                || canonical_providers(providers).map_err(sql_error)? != providers
                || !match (text("status")?, &row["reason"], &row["module_id"]) {
                    ("confirmed", Value::Null, Value::Null) => true,
                    ("waiting", Value::String(reason), Value::Null | Value::String(_)) => {
                        matches!(reason.as_str(), "restarting" | "too_old" | "not_confirmed")
                    }
                    _ => false,
                }
            {
                return Err(bad_row());
            }
            number("updated_at_ms")?;
        }
        _ => return Err(bad_row()),
    }
    Ok(())
}

/// A superseding snapshot may replace assignments, but not forget that a
/// restriction began or that an assignment ID has already been used.
pub(crate) fn validate_supersede(
    before: &SharedState,
    after: &ProjectEntry,
) -> rusqlite::Result<()> {
    let keys = |table: &str, key: &str| {
        after
            .tables
            .get(table)
            .into_iter()
            .flat_map(|changes| &changes.upsert)
            .filter_map(|row| row.get(key).and_then(Value::as_str))
            .collect::<BTreeSet<_>>()
    };
    let restriction = |row: &SharedRow| {
        Some((
            row.get("restriction_revision")?.as_i64()?,
            row.get("broad_access_restricted")?.as_i64()?,
        ))
    };
    let restrictions = after
        .tables
        .get("mail_restriction")
        .into_iter()
        .flat_map(|changes| &changes.upsert)
        .filter_map(|row| Some((row.get("agent_id")?.as_str()?, restriction(row)?)))
        .collect::<BTreeMap<_, _>>();
    for row in before.rows("mail_restriction") {
        let next = row
            .get("agent_id")
            .and_then(Value::as_str)
            .and_then(|id| restrictions.get(id));
        // At the same revision, enforcement wins over a conflicting lift.
        if !matches!((restriction(row), next), (Some(old), Some(new)) if new >= &old) {
            return Err(sql_error(invalid(
                "Snapshot forgets mail restrictions or assignment IDs",
            )));
        }
    }
    let assigned = keys("mail_assignment", "assignment_id");
    let removed = keys("mail_assignment_tombstone", "assignment_id");
    if before
        .rows("mail_assignment_tombstone")
        .iter()
        .any(|row| !removed.contains(row["assignment_id"].as_str().unwrap_or_default()))
        || before.rows("mail_assignment").iter().any(|row| {
            let id = row["assignment_id"].as_str().unwrap_or_default();
            !removed.contains(id) && !assigned.contains(id)
        })
    {
        return Err(sql_error(invalid(
            "Snapshot forgets mail restrictions or assignment IDs",
        )));
    }
    Ok(())
}

pub(crate) fn validate_snapshot_projection(tx: &Transaction<'_>) -> rusqlite::Result<()> {
    let conn: &Connection = tx;
    let inconsistent: bool = conn.query_row(
        "SELECT EXISTS(
            SELECT 1 FROM mail_assignment a LEFT JOIN agent f USING(agent_id)
            LEFT JOIN mail_restriction r USING(agent_id)
            LEFT JOIN mail_assignment_tombstone t USING(assignment_id)
            WHERE f.agent_id IS NULL OR f.terminal_reason IS NOT NULL
                OR r.agent_id IS NULL OR r.broad_access_restricted != 1 OR t.assignment_id IS NOT NULL
         ) OR EXISTS(
            SELECT 1 FROM mail_assignment GROUP BY agent_id HAVING count(*)>?1
         ) OR EXISTS(
            SELECT 1 FROM mail_assignment_history GROUP BY assignment_id HAVING count(*)>?2
         ) OR EXISTS(
            SELECT 1 FROM (
                SELECT *,lead(effective_ms) OVER (PARTITION BY assignment_id ORDER BY revision) AS next_ms
                FROM mail_assignment_history
            ) h LEFT JOIN mail_assignment a USING(assignment_id)
            WHERE a.effective_ms IS NULL OR h.revision>=a.revision
                OR h.until_ms!=COALESCE(h.next_ms,a.effective_ms)
         ) OR EXISTS(
            SELECT 1 FROM mail_computer_ack c LEFT JOIN mail_restriction r USING(agent_id)
            WHERE r.agent_id IS NULL OR c.restriction_revision>r.restriction_revision
         )",
        (MAX_ASSIGNMENTS, MAX_PRIOR_RULES),
        |r| r.get(0),
    )?;
    if inconsistent {
        Err(sql_error(invalid("Inconsistent mail snapshot")))
    } else {
        Ok(())
    }
}
