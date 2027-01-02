use super::*;

pub(crate) const V89_RECONCILE_FENCE: &str = "
ALTER TABLE hub_recovery_incident ADD COLUMN abandoned INTEGER NOT NULL DEFAULT 0 CHECK(abandoned IN (0,1));
ALTER TABLE hub_leave_reservation ADD COLUMN parted_incident_id TEXT;
ALTER TABLE hub_leave_receipt ADD COLUMN parted_incident_id TEXT;";

#[derive(Debug, Eq, PartialEq)]
pub struct FenceHistory {
    pub incident: IncidentIdentity,
    pub installed: InstalledLog,
    pub entries: Option<Vec<Vec<u8>>>,
}

pub enum FenceResolution {
    Unchanged,
    Ended,
    Replaced(Incident),
}

fn history(conn: &Connection) -> rusqlite::Result<Option<FenceHistory>> {
    let Some(open) = incident(conn)? else {
        return Ok(None);
    };
    let blocked = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM pending_reconcile UNION ALL SELECT 1 FROM pending_join)",
        [],
        |r| r.get::<_, bool>(0),
    )?;
    if blocked || crate::hub_leave::reserved(conn)? {
        return Ok(None);
    }
    let Some(installed) = installed_log(conn)? else {
        return Ok(None);
    };
    let entries = if crate::hub_store::log_wire_complete(conn)? {
        let mut statement = conn.prepare(
            "SELECT bytes FROM hub_log_entry WHERE position>?1 AND position<=?2 ORDER BY position",
        )?;
        let bytes = statement
            .query_map(params![installed.base, installed.applied], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        Some(bytes)
    } else {
        None
    };
    Ok(Some(FenceHistory {
        incident: open.identity,
        installed,
        entries,
    }))
}

pub(crate) fn end(tx: &Transaction<'_>, identity: &IncidentIdentity) -> rusqlite::Result<()> {
    crate::hub_recovery::abandon(tx, identity)?;
    crate::hub_move::observe_switch(tx, &identity.hub_id)?;
    tx.execute(
        "DELETE FROM hub_reconcile_incident WHERE incident_id=?1",
        [&identity.incident_id],
    )?;
    Ok(())
}

impl RegistryStore {
    pub fn reconcile_fence_history(&self) -> Result<Option<FenceHistory>, RegistryError> {
        self.read(history)
    }

    pub fn resolve_reconcile_fence(
        &self,
        compared: &FenceHistory,
        same_hub: bool,
        replacement: Option<(&str, u64)>,
        now: i64,
    ) -> Result<FenceResolution, RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
                if history(tx)?.as_ref() != Some(compared)
                    || (same_hub && incident(tx)?.is_some_and(|open| open.hold_acknowledged))
                {
                    return Ok(FenceResolution::Unchanged);
                }
                end(tx, &compared.incident)?;
                let Some((hub, head)) = replacement else {
                    return Ok(FenceResolution::Ended);
                };
                let mut identity = compared.incident.clone();
                identity.incident_id = crate::hub_leave::new_id()
                    .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
                identity.hub_id = hub.to_owned();
                insert_incident(
                    tx,
                    &identity,
                    Cause::ListsParted,
                    now,
                    compared.installed.applied - compared.installed.base,
                    Some(head),
                )?;
                Ok(FenceResolution::Replaced(incident(tx)?.ok_or_else(stale)?))
            })
            .map_err(RegistryError::Store)
    }
}
