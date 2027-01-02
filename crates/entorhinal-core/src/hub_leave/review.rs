use super::{no_join, not_cancellable, LeaveCandidate, ObservedJoin};
use crate::{hub_move, mutations::domain, RegistryError};
use rusqlite::{Connection, OptionalExtension};
use serde_json::json;

pub(crate) const V84_HUB_LEAVE_REVIEW: &str = "
ALTER TABLE hub_leave_reservation RENAME TO hub_leave_reservation_v80;
CREATE TABLE hub_leave_reservation (
    id INTEGER PRIMARY KEY CHECK(id=1),
    request_key TEXT NOT NULL,
    reservation_id TEXT NOT NULL,
    join_id TEXT NOT NULL,
    hub_id TEXT NOT NULL,
    installed_hub_id TEXT NOT NULL,
    fleet_id TEXT,
    target_generation TEXT,
    saved_join_id TEXT
);
INSERT INTO hub_leave_reservation SELECT *,NULL,NULL FROM hub_leave_reservation_v80;
DROP TABLE hub_leave_reservation_v80;
ALTER TABLE hub_leave_receipt ADD COLUMN target_generation TEXT;
ALTER TABLE hub_leave_receipt ADD COLUMN saved_join_id TEXT;";

pub struct SelectedHub {
    pub id: String,
    pub generation: u64,
    pub observed: Option<ObservedJoin>,
}

fn not_ready() -> RegistryError {
    domain(
        "hub_not_ready",
        "the selected hub's fleet is not known yet; retry",
    )
}

pub(super) fn candidate(
    conn: &Connection,
    own: Option<&str>,
    selected: &SelectedHub,
) -> rusqlite::Result<Result<LeaveCandidate, RegistryError>> {
    candidate_for(conn, own, selected, false)
}

pub(crate) fn candidate_for(
    conn: &Connection,
    own: Option<&str>,
    selected: &SelectedHub,
    own_lists: bool,
) -> rusqlite::Result<Result<LeaveCandidate, RegistryError>> {
    let saved = conn
        .query_row(
            "SELECT join_id,hub_id,fleet_id,old_fleet_id,step FROM pending_join WHERE id=1",
            [],
            |r| {
                Ok((
                    r.get::<_, Option<String>>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, i64>(4)?,
                ))
            },
        )
        .optional()?;
    if saved.as_ref().is_some_and(|(_, _, _, _, step)| *step != 0) {
        return Ok(Err(not_cancellable()));
    }
    let installed = hub_move::installed_id(conn)?;
    let parted = if saved.is_none() && installed.as_deref().is_some_and(|id| id != selected.id) {
        parted_at(conn, &selected.id)?
    } else {
        None
    };
    if parted.is_none() && !own_lists {
        let members = crate::hub_store::active_hub_members(conn)?;
        if members.len() != 1 || own.is_none_or(|id| !members.contains(id)) {
            return Ok(Err(domain(
                "hub_has_other_members",
                "the installed fleet is not verified as standalone",
            )));
        }
    }
    let Some(installed_hub_id) = installed.filter(|id| entorhinal_catalog::is_hex(id, 64)) else {
        return Ok(Err(not_cancellable()));
    };
    if selected.id == installed_hub_id {
        return Ok(Err(no_join()));
    }
    let (source, identity, fleet_id, old_fleet, saved_join_id) = match (saved, parted.as_ref()) {
        (Some((Some(join_id), hub_id, fleet_id, old_fleet, 0)), _) if hub_id == selected.id => (
            "saved",
            join_id.clone(),
            Some(fleet_id),
            old_fleet,
            Some(join_id),
        ),
        (Some((Some(_), _, _, _, 0)), _) => return Ok(Err(not_ready())),
        (Some(_), _) => return Ok(Err(not_cancellable())),
        (None, Some(open)) => (
            "parted",
            open.incident_id.clone(),
            None,
            open.fleet_id.clone(),
            None,
        ),
        (None, None) => match &selected.observed {
            Some(join) if join.hub_id == selected.id => (
                "observed",
                join.join_id.clone(),
                Some(join.fleet_id.clone()),
                join.old_fleet.clone(),
                None,
            ),
            _ => match offline_origin(conn, &selected.id)? {
                Some((key, old_fleet)) => ("committed_move", key, None, old_fleet, None),
                None => return Ok(Err(not_ready())),
            },
        },
    };
    let journal_generation: i64 = conn.query_row(
        "SELECT COALESCE(MAX(seq),0) FROM registry_journal",
        [],
        |r| r.get(0),
    )?;
    // The opaque wire id binds the exact review, not just the saved join row.
    // A fleet discovered after preview changes the review even on the same hub.
    let body = json!([
        "hub-leave-review/v1",
        source,
        identity,
        selected.id,
        selected.generation,
        installed_hub_id,
        fleet_id,
        old_fleet,
        journal_generation,
    ]);
    let digest = entorhinal_catalog::sha256_hex(body.to_string());
    Ok(Ok(LeaveCandidate {
        binding: super::JoinBinding {
            join_id: digest[..32].to_owned(),
            hub_id: selected.id.clone(),
            installed_hub_id,
            fleet_id,
        },
        old_fleet,
        target_generation: selected.generation,
        saved_join_id,
        parted_incident_id: parted.map(|open| open.incident_id),
    }))
}

pub(super) fn parted_at(
    conn: &Connection,
    selected: &str,
) -> rusqlite::Result<Option<crate::hub_reconcile::IncidentIdentity>> {
    let Some(open) = crate::hub_reconcile::incident(conn)? else {
        return Ok(None);
    };
    if open.cause != crate::hub_reconcile::Cause::ListsParted || open.identity.hub_id != selected {
        return Ok(None);
    }
    let pending = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM pending_reconcile UNION ALL SELECT 1 FROM pending_join)",
        [],
        |r| r.get::<_, bool>(0),
    )?;
    Ok((!pending).then_some(open.identity))
}

fn offline_origin(conn: &Connection, selected: &str) -> rusqlite::Result<Option<(String, String)>> {
    // A configured hub alone does not prove that the operator started a move.
    // Use the active committed switch and the first applied entry of the origin.
    conn.query_row(
        "SELECT hold.request_key, writer.entry_id
         FROM hub_move_committed_hold hold
         JOIN hub_move_receipt receipt USING(request_key)
         JOIN identity_log_state state ON state.id=1
         JOIN hub_log_writer writer ON writer.position=state.hub_log_base+1
         WHERE state.last_applied_position>=writer.position
           AND receipt.committed=1 AND receipt.target_hub_id=?1",
        [selected],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .optional()
}
