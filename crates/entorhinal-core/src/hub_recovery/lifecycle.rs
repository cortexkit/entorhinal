use super::*;

pub const RECOVERY_RETENTION_MS: i64 = 400 * 24 * 60 * 60 * 1_000;

#[derive(Debug)]
pub struct RecoveryIncident {
    pub incident_id: String,
    pub fleet_id: String,
    pub hub_id: String,
    pub finished_at: Option<i64>,
    pub fact_revision: u64,
}

pub(super) fn open(tx: &Transaction<'_>, id: &str, hub: &str, fleet: &str) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT OR IGNORE INTO hub_recovery_incident(incident_id,hub_id,fleet_id) VALUES(?1,?2,?3)",
        params![id, hub, fleet],
    )?;
    Ok(())
}

pub(super) fn page_start(row: &VerifiedRecoveryRecord) -> Option<&str> {
    (row.kind == "page")
        .then_some(row.recovery_id.as_deref())
        .flatten()
}

/// A recovery that still collects evidence on `hub`. An abandoned one collects
/// none, and going to another hub is how Connected Devices ends its part.
pub(crate) fn open_on(conn: &Connection, hub: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM hub_recovery_incident WHERE hub_id=?1 AND finished_at IS NULL AND abandoned=0)",
        [hub], |r| r.get(0),
    )
}

pub(super) fn ignored(
    conn: &Connection,
    id: &str,
    hub: &str,
    fleet: &str,
    page_start: Option<&str>,
) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM hub_recovery_incident i WHERE incident_id=?1 AND hub_id=?2 AND fleet_id=?3
          AND (abandoned=1 OR expired_at IS NOT NULL OR EXISTS (SELECT 1 FROM json_each(i.settled_starts) WHERE value=?4)))",
        params![id, hub, fleet, page_start],
        |r| r.get(0),
    )
}

pub(crate) fn abandon(
    tx: &Transaction<'_>,
    identity: &crate::hub_reconcile::IncidentIdentity,
) -> rusqlite::Result<()> {
    let id = &identity.incident_id;
    // Keep the status row until Connected Devices reports that its hold ended.
    if tx.execute(
        "UPDATE hub_recovery_incident SET abandoned=1,fact_revision=fact_revision+1
         WHERE incident_id=?1 AND hub_id=?2 AND fleet_id=?3",
        params![id, identity.hub_id, identity.fleet_id],
    )? != 0
    {
        tx.execute(
            "DELETE FROM hub_recovery_record WHERE incident_id=?1 AND state='waiting'",
            [id],
        )?;
        tx.execute(
            "UPDATE hub_recovery_record SET needs_publish=0,handed_off=1,waiting_candidate=NULL
                    WHERE incident_id=?1",
            [id],
        )?;
        advance_revision(tx)?;
    }
    Ok(())
}

impl RegistryStore {
    pub fn hub_recovery_ignored(
        &self,
        id: &str,
        hub: &str,
        fleet: &str,
        page_start: Option<&str>,
    ) -> Result<bool, RegistryError> {
        self.read(|conn| ignored(conn, id, hub, fleet, page_start))
    }

    pub fn hub_recovery_finished(&self, id: &str) -> Result<bool, RegistryError> {
        self.read(|conn| conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM hub_recovery_incident WHERE incident_id=?1 AND finished_at IS NOT NULL)",
            [id], |r| r.get(0),
        ))
    }

    pub fn hub_recovery_incidents(
        &self,
        finished: bool,
    ) -> Result<Vec<RecoveryIncident>, RegistryError> {
        self.read(|conn| conn.prepare(
            "SELECT incident_id, fleet_id, hub_id, finished_at, fact_revision FROM hub_recovery_incident
              WHERE (finished_at IS NOT NULL)=?1 AND expired_at IS NULL ORDER BY incident_id",
        )?.query_map([finished], |r| Ok(RecoveryIncident {
            incident_id: r.get(0)?, fleet_id: r.get(1)?, hub_id: r.get(2)?, finished_at: r.get(3)?, fact_revision: unsigned(r,4)?,
        }))?.collect())
    }

    pub fn finish_hub_recovery(
        &self,
        id: &str,
        phase: &str,
        now: i64,
    ) -> Result<bool, RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
                Ok(tx.execute(
                    "UPDATE hub_recovery_incident SET finished_phase=?2,finished_at=?3
             WHERE incident_id=?1 AND finished_at IS NULL",
                    params![id, phase, now],
                )? != 0)
            })
            .map_err(RegistryError::Store)
    }

    /// End an abandoned recovery that Connected Devices has never heard of.
    /// It can't report an end for it, and nothing is paused there.
    pub fn finish_unknown_hub_recovery(&self, id: &str, now: i64) -> Result<bool, RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
                Ok(tx.execute(
                    "UPDATE hub_recovery_incident SET finished_phase='overridden',finished_at=?2
             WHERE incident_id=?1 AND abandoned=1 AND finished_at IS NULL",
                    params![id, now],
                )? != 0)
            })
            .map_err(RegistryError::Store)
    }

    pub fn hub_recovery_starts_to_clean(
        &self,
        id: &str,
    ) -> Result<Vec<(String, Vec<u8>)>, RegistryError> {
        self.read(|conn| conn.prepare(
            "SELECT r.key,r.envelope FROM hub_recovery_record r JOIN hub_recovery_incident i USING(incident_id)
              WHERE r.incident_id=?1 AND r.kind='start' AND r.state='verified'
                AND NOT EXISTS(SELECT 1 FROM json_each(i.cleaned_starts) WHERE value=r.recovery_id)",
        )?.query_map([id], |r| Ok((r.get(0)?,r.get(1)?)))?.collect())
    }

    pub fn mark_hub_recovery_receipt_verified(
        &self,
        key: &str,
        digest: &str,
    ) -> Result<(), RegistryError> {
        self.db.with_conn_fenced(|tx| {
            tx.execute("UPDATE hub_recovery_record SET receipt_verified=1
                        WHERE key=?1 AND kind='receipt' AND body_sha256=?2 AND state='verified' AND receipt_verified=0",
                       params![key,digest])?;
            Ok(())
        }).map_err(RegistryError::Store)
    }

    pub fn hub_recovery_receipt_verified(
        &self,
        key: &str,
        digest: &str,
    ) -> Result<bool, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM hub_recovery_record
              WHERE key=?1 AND body_sha256=?2 AND state='verified' AND receipt_verified=1)",
                params![key, digest],
                |r| r.get(0),
            )
        })
    }

    pub fn mark_hub_recovery_settled(
        &self,
        id: &str,
        hub: &str,
        fleet: &str,
        start: &str,
        revision: u64,
    ) -> Result<bool, RegistryError> {
        self.db.with_conn_fenced(|tx| {
            let current = snapshot(tx)?;
            if current.hub_id.as_deref() != Some(hub) || current.fleet_id.as_deref() != Some(fleet) {
                return Ok(false);
            }
            if ignored(tx,id,hub,fleet,Some(start))? {
                return Ok(true);
            }
            // A concurrent fact can invalidate the proof used for this decision.
            if revision != current.revision {
                return Ok(false);
            }
            Ok(tx.execute(
                "UPDATE hub_recovery_incident SET settled_starts=json_insert(settled_starts,'$[#]',?4)
                  WHERE incident_id=?1 AND hub_id=?2 AND fleet_id=?3 AND fact_revision<=?5",
                params![id,hub,fleet,start,crate::sql_integer::to_i64(revision)?],
            )? != 0)
        }).map_err(RegistryError::Store)
    }

    pub fn clean_hub_recovery_pages(
        &self,
        id: &str,
        hub: &str,
        fleet: &str,
        start: &str,
    ) -> Result<(), RegistryError> {
        self.db.with_conn_fenced(|tx| {
            if tx.execute(
                "UPDATE hub_recovery_incident SET cleaned_starts=json_insert(cleaned_starts,'$[#]',?4)
                  WHERE incident_id=?1 AND hub_id=?2 AND fleet_id=?3 AND finished_at IS NOT NULL AND expired_at IS NULL
                    AND EXISTS(SELECT 1 FROM json_each(settled_starts) WHERE value=?4)
                    AND NOT EXISTS(SELECT 1 FROM json_each(cleaned_starts) WHERE value=?4)", params![id,hub,fleet,start],
            )? != 0 {
                tx.execute("DELETE FROM hub_recovery_record WHERE incident_id=?1 AND recovery_id=?2 AND kind='page'", params![id,start])?;
            }
            Ok(())
        }).map_err(RegistryError::Store)
    }

    pub fn hub_recovery_owned_records(
        &self,
        id: &str,
        own: &str,
    ) -> Result<Vec<(String, Vec<u8>)>, RegistryError> {
        self.read(|conn| conn.prepare(
            "SELECT key,envelope FROM hub_recovery_record WHERE incident_id=?1 AND signer=?2 AND state='verified'",
        )?.query_map(params![id,own], |r| Ok((r.get(0)?,r.get(1)?)))?.collect())
    }

    pub fn expire_hub_recovery(&self, id: &str, now: i64) -> Result<(), RegistryError> {
        self.db.with_conn_fenced(|tx| {
            if tx.execute(
                "UPDATE hub_recovery_incident SET expired_at=?2,settled_starts='[]',cleaned_starts='[]'
                  WHERE incident_id=?1 AND expired_at IS NULL AND finished_at<=?3", params![id,now,now.saturating_sub(RECOVERY_RETENTION_MS)],
            )? != 0 {
                tx.execute("DELETE FROM hub_recovery_record WHERE incident_id=?1", [id])?;
            }
            Ok(())
        }).map_err(RegistryError::Store)
    }
}
