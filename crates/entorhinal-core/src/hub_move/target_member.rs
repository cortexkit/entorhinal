use super::{existing_admission, HubMoveAdmission, MoveRequest};
use crate::RegistryError;
use rusqlite::Connection;

pub(super) fn precheck(
    conn: &Connection,
    request: &MoveRequest<'_>,
    now_ms: i64,
) -> rusqlite::Result<Result<Option<HubMoveAdmission>, RegistryError>> {
    let existing = existing_admission(conn, request, now_ms)?;
    if !matches!(existing, Ok(None)) || !request.target_must_be_member {
        return Ok(existing);
    }
    let Some(target) = request.target else {
        return Ok(Err(crate::mutations::domain(
            "invalid_params",
            "target_must_be_member requires a target_machine_id",
        )));
    };
    let Some(target) = target else {
        return Ok(Ok(Some(HubMoveAdmission::TargetNotJoined {
            machine_id: None,
            name: None,
            local: false,
        })));
    };
    let is_self = request.own.filter(|own| crate::member_box::valid_id(own)) == Some(target)
        || (request.own.is_none()
            && crate::member_box::own_row(conn)?.is_some_and(|own| own.box_id == target));
    if (is_self
        && conn.query_row(
            "SELECT state='disabled' FROM identity_log_state WHERE id=1",
            [],
            |row| row.get::<_, bool>(0),
        )?)
        || crate::hub_store::active_hub_members(conn)?.contains(target)
    {
        return Ok(Ok(None));
    }
    let name = crate::claim_cache::holder_name(conn, Some(target))?;
    Ok(Ok(Some(HubMoveAdmission::TargetNotJoined {
        machine_id: Some(target.to_owned()),
        name,
        local: is_self,
    })))
}
