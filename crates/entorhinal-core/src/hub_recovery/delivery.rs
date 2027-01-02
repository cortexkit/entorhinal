use super::*;

pub enum OutgoingPage {
    ChangedScope,
    Expired,
    Records(Vec<(String, Vec<u8>)>),
}

pub struct RecoveryWork {
    pub key: String,
    pub envelope: Vec<u8>,
    pub waiting: bool,
    pub publish: bool,
    pub handoff: bool,
}

impl RegistryStore {
    pub fn hub_recovery_outgoing(
        &self,
        expected: &RecoverySnapshot,
        after: &str,
        since: u64,
    ) -> Result<OutgoingPage, RegistryError> {
        self.read(|tx| {
            let current = snapshot(tx)?;
            if &current != expected {
                return Ok(OutgoingPage::ChangedScope);
            }
            let scope = (&current.fleet_id, &current.hub_id);
            if since > current.revision || tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM hub_recovery_record WHERE key<=?1 AND changed_revision>?2
                 AND json_extract(CAST(envelope AS TEXT),'$.body.fleet_id')=?3
                 AND json_extract(CAST(envelope AS TEXT),'$.body.hub_id')=?4)",
                params![after, crate::sql_integer::to_i64(since)?, scope.0, scope.1], |r| r.get::<_, bool>(0),
            )? {
                return Ok(OutgoingPage::Expired);
            }
            let records = tx.prepare(
                "SELECT key,envelope FROM hub_recovery_record r WHERE state='verified' AND key>?1 AND changed_revision<=?2
                 AND json_extract(CAST(envelope AS TEXT),'$.body.fleet_id')=?3
                  AND json_extract(CAST(envelope AS TEXT),'$.body.hub_id')=?4
                  AND NOT EXISTS(SELECT 1 FROM hub_recovery_incident i WHERE i.incident_id=r.incident_id AND i.abandoned=1)
                  AND NOT (kind='page' AND EXISTS(SELECT 1 FROM hub_recovery_incident i, json_each(i.settled_starts) s
                    WHERE i.incident_id=r.incident_id AND i.fleet_id=?3 AND i.hub_id=?4 AND s.value=r.recovery_id))
                  ORDER BY key LIMIT 11",
            )?.query_map(params![after, crate::sql_integer::to_i64(since)?, scope.0, scope.1], |r| Ok((r.get(0)?, r.get(1)?)))?.collect::<rusqlite::Result<_>>()?;
            Ok(OutgoingPage::Records(records))
        })
    }

    pub fn save_hub_recovery_intent(
        &self,
        hub: &str,
        fleet: &str,
        intent: RecoveryIntent,
    ) -> Result<(), RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
                if scope_matches(tx, hub, fleet)? {
                    save_intents(tx, &[intent])?;
                }
                Ok(())
            })
            .map_err(RegistryError::Store)
    }

    pub fn save_reconcile_hold_intent(
        &self,
        identity: &crate::hub_reconcile::IncidentIdentity,
        intent: RecoveryIntent,
    ) -> Result<bool, RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
                if crate::hub_reconcile::incident(tx)?.is_none_or(|open| open.identity != *identity)
                    || crate::hub_store::fleet_identity(tx)?.as_ref() != Some(&identity.fleet_id)
                {
                    return Ok(false);
                }
                // Before reset the intent belongs to the compared hub, not the
                // installed one. Delivery still requires an installed scope.
                save_intents(tx, &[intent])?;
                Ok(true)
            })
            .map_err(RegistryError::Store)
    }

    pub fn keep_hub_recovery_waiting(
        &self,
        hub: &str,
        fleet: &str,
        row: &VerifiedRecoveryRecord,
    ) -> Result<bool, RegistryError> {
        self.db.with_conn_fenced(|tx| {
            if scope_matches(tx, hub, fleet)? {
                if lifecycle::ignored(tx, &row.incident_id, hub, fleet, lifecycle::page_start(row))? {
                    return Ok(false);
                }
                // Waiting bodies carry no authority and do not consume the verified
                // incident budget. The bucket itself bounds the source of these rows.
                let waiting = tx.execute(
                    "INSERT INTO hub_recovery_record(key,kind,incident_id,recovery_id,signer,page_index,envelope,body_sha256,state)
                     VALUES(?1,?2,?3,?4,?5,?6,?7,?8,'waiting') ON CONFLICT(key) DO UPDATE
                     SET envelope=excluded.envelope,body_sha256=excluded.body_sha256
                     WHERE hub_recovery_record.state='waiting' AND hub_recovery_record.intent IS NULL
                     AND hub_recovery_record.envelope != excluded.envelope",
                    params![row.key,row.kind,row.incident_id,row.recovery_id,row.signer,row.page_index,row.envelope,row.body_sha256],
                )?;
                // A waiting bucket value must not hide an already verified one.
                let candidate = tx.execute(
                    "UPDATE hub_recovery_record SET needs_publish=CASE WHEN envelope=?2 THEN 0 ELSE needs_publish END,
                     waiting_candidate=CASE WHEN envelope!=?2 THEN ?2 END WHERE key=?1 AND state='verified'
                     AND ((envelope!=?2 AND waiting_candidate IS NOT ?2) OR
                          (envelope=?2 AND waiting_candidate IS NOT NULL))",
                    params![row.key, row.envelope],
                )?;
                return Ok(waiting != 0 || candidate != 0);
            }
            Ok(false)
        }).map_err(RegistryError::Store)
    }

    pub fn has_hub_recovery_work(&self, own: &str) -> Result<bool, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM hub_recovery_record r WHERE
              ((state='waiting' AND (envelope IS NOT NULL OR signer=?1)) OR
             (state='verified' AND (waiting_candidate IS NOT NULL OR needs_publish=1 OR
                  (kind IN ('hold','start') AND signer!=?1 AND handed_off=0))))
              AND NOT (kind='page' AND EXISTS(SELECT 1 FROM hub_recovery_incident i, json_each(i.settled_starts) s
                WHERE i.incident_id=r.incident_id AND s.value=r.recovery_id)))",
                [own],
                |r| r.get(0),
            )
        })
    }

    pub fn hub_recovery_work(
        &self,
        own: &str,
        after: &str,
    ) -> Result<Vec<RecoveryWork>, RegistryError> {
        self.read(|conn| conn.prepare(
            "SELECT key,COALESCE(waiting_candidate,envelope),state='waiting' OR waiting_candidate IS NOT NULL,
             needs_publish,kind IN ('hold','start') AND signer!=?1 AND handed_off=0
              FROM hub_recovery_record r WHERE key>?2 AND envelope IS NOT NULL AND
             (state='waiting' OR (state='verified' AND (waiting_candidate IS NOT NULL OR needs_publish=1 OR (kind IN ('hold','start') AND signer!=?1 AND handed_off=0))))
              AND NOT (kind='page' AND EXISTS(SELECT 1 FROM hub_recovery_incident i, json_each(i.settled_starts) s
                WHERE i.incident_id=r.incident_id AND s.value=r.recovery_id))
             ORDER BY key LIMIT 32",
        )?.query_map(params![own, after], |r| Ok(RecoveryWork {
            key: r.get(0)?, envelope: r.get(1)?, waiting: r.get(2)?, publish: r.get(3)?, handoff: r.get(4)?,
        }))?.collect())
    }

    pub fn settle_hub_recovery_work(
        &self,
        hub: &str,
        fleet: &str,
        key: &str,
        bytes: &[u8],
        settlement: RecoverySettlement,
    ) -> Result<(), RegistryError> {
        let statement = match settlement {
            RecoverySettlement::DiscardWaiting => "DELETE FROM hub_recovery_record WHERE key=?1 AND envelope=?2 AND state='waiting'",
            RecoverySettlement::Published => "UPDATE hub_recovery_record SET needs_publish=0 WHERE key=?1 AND envelope=?2 AND state='verified'",
            RecoverySettlement::HandedOff => "UPDATE hub_recovery_record SET handed_off=1 WHERE key=?1 AND envelope=?2 AND state='verified'",
            RecoverySettlement::HandoffRefused => "UPDATE hub_recovery_record SET handed_off=2 WHERE key=?1 AND envelope=?2 AND state='verified'",
        };
        self.db
            .with_conn_fenced(|tx| {
                if scope_matches(tx, hub, fleet)? {
                    tx.execute(statement, params![key, bytes])?;
                    if matches!(settlement, RecoverySettlement::DiscardWaiting) {
                        tx.execute("UPDATE hub_recovery_record SET waiting_candidate=NULL WHERE key=?1 AND waiting_candidate=?2", params![key,bytes])?;
                    }
                }
                Ok(())
            })
            .map_err(RegistryError::Store)
    }

    pub fn hub_recovery_hold_handoff(&self, key: &str) -> Result<Option<bool>, RegistryError> {
        self.read(|conn| conn.query_row(
            "SELECT handed_off=1 FROM hub_recovery_record WHERE key=?1 AND state='verified' AND handed_off!=0",
            [key], |r| r.get(0),
        ).optional())
    }
}

#[derive(Clone, Copy)]
pub enum RecoverySettlement {
    DiscardWaiting,
    Published,
    HandedOff,
    HandoffRefused,
}
