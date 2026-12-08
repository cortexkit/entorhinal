use super::{read, InstallSelection};
use crate::agent::consent::{ConsentRequest, ConsentTransaction, RequestState};
use crate::agent::AgentMutationError;
use crate::catalog_agent::{
    approve_saved_review, read_review_card, CatalogPin, CatalogReviewApproval,
};
use crate::{RegistryError, RegistryStore};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Only a presence check on the computer that stores the approval can grant
/// trust for the package identities disclosed in that check.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum InstallApprovalSource {
    ComputerPrompt,
    CardWithComputerPresence,
    DesktopSkipped,
    FedPhone,
    HireAsk,
    NoQuestion,
    Default,
}

impl InstallApprovalSource {
    fn checked_here(self) -> bool {
        matches!(self, Self::ComputerPrompt | Self::CardWithComputerPresence)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct InstallApprovalWrite {
    pub source: InstallApprovalSource,
    pub packages: Vec<CatalogPin>,
    pub review: Option<(ConsentRequest, CatalogReviewApproval)>,
}

fn record_packages(conn: &Connection, packages: &[CatalogPin]) -> rusqlite::Result<()> {
    for pin in packages {
        conn.execute(
            "INSERT OR IGNORE INTO catalog_install_approval VALUES(?1,?2,?3,?4)",
            params![
                pin.name,
                pin.version,
                pin.manifest_sha256,
                pin.archive_sha256
            ],
        )?;
    }
    Ok(())
}

pub(super) fn pending_card(conn: &Connection) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT card_id FROM catalog_install_pending_proof",
        [],
        |r| r.get(0),
    )
    .optional()
}

fn save_pending_card(
    conn: &Connection,
    selection: &InstallSelection,
    id: &str,
) -> rusqlite::Result<bool> {
    let Some(card) = read_review_card(conn, id)? else {
        return Ok(true);
    };
    if (card.facts.is_empty() && card.picks.is_none())
        || !selection
            .pins
            .iter()
            .any(|pin| pin.name == card.name && pin.version == card.version)
    {
        return Ok(true);
    }
    let changed = conn.execute(
        "INSERT INTO catalog_install_pending_proof VALUES(1,?1,?2,?3) ON CONFLICT(slot) DO UPDATE SET card_id=excluded.card_id WHERE card_id=excluded.card_id",
        params![card.name, card.version, id],
    )?;
    Ok(changed != 0)
}

pub(super) fn prune_missing_proof(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute("DELETE FROM catalog_install_pending_proof AS p WHERE NOT EXISTS (SELECT 1 FROM catalog_install_pin WHERE name=p.name AND version=p.version)", [])?;
    Ok(())
}

pub(super) fn finish_activated_proof(conn: &Connection, generation: &str) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM catalog_install_pending_proof AS p WHERE EXISTS (
        SELECT 1 FROM catalog_generation AS g, json_each(g.install_pins,'$.pins') AS root
        WHERE g.generation_id=?1 AND json_extract(root.value,'$.name')=p.name
          AND json_extract(root.value,'$.version')=p.version)",
        [generation],
    )?;
    Ok(())
}

pub(crate) fn migrate_legacy_approvals(conn: &Connection) -> rusqlite::Result<()> {
    let pending: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='catalog_install_approval_v47')",
        [],
        |r| r.get(0),
    )?;
    if !pending {
        return Ok(());
    }
    // The old key hashes canonical JSON; SQL alone cannot recompute it. Keep
    // the source table until conversion commits so a crash can safely retry.
    let tx = conn.unchecked_transaction()?;
    let selection = read(&tx)?;
    let old: Option<Option<String>> = tx
        .query_row(
            "SELECT card_id FROM catalog_install_approval_v47 WHERE pin_digest=?1",
            [selection.legacy_digest()?],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(card) = old {
        record_packages(&tx, &selection.closure)?;
        if let Some(card) = card {
            save_pending_card(&tx, &selection, &card)?;
            if let Some(active) = tx.query_row(
                "SELECT generation_id FROM catalog_generation WHERE target='install' AND state IN ('active','degraded')",
                [], |r| r.get::<_, String>(0),
            ).optional()? {
                finish_activated_proof(&tx, &active)?;
            }
        }
    }
    tx.execute_batch("DROP TABLE catalog_install_approval_v47")?;
    tx.commit()
}

impl InstallApprovalWrite {
    pub(crate) fn apply(
        &self,
        tx: &Transaction<'_>,
        digest: &str,
        outcome: &Value,
        now: i64,
    ) -> Result<(), RegistryError> {
        let selection = read(tx)?;
        if selection.digest()? != digest
            || self
                .packages
                .iter()
                .any(|pin| !selection.closure.contains(pin))
        {
            return Err(crate::mutations::domain(
                "operator_approval_stale",
                "computer install pins changed before recording approval",
            ));
        }
        if self.source.checked_here() {
            record_packages(tx, &self.packages)?;
        }
        if let Some((request, approval)) = &self.review {
            approve_saved_review(tx, request, approval.clone(), now)?;
            if !save_pending_card(tx, &selection, &approval.id)? {
                return Err(crate::mutations::domain(
                    "install_review_pending",
                    "another install review is waiting for activation",
                ));
            }
            ConsentTransaction { tx }.finish_request(
                &request.identity,
                &request.args_digest,
                RequestState::Applied,
                outcome,
            )?;
        }
        Ok(())
    }
}

impl RegistryStore {
    pub fn catalog_install_has_local_approval(
        &self,
        pin: &CatalogPin,
    ) -> Result<bool, RegistryError> {
        self.read(|conn| conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM catalog_install_approval WHERE name=?1 AND version=?2 AND manifest_sha256=?3 AND archive_sha256=?4)",
            params![pin.name, pin.version, pin.manifest_sha256, pin.archive_sha256], |r| r.get(0),
        ))
    }

    pub fn catalog_pending_install_card(&self) -> Result<Option<String>, RegistryError> {
        self.read(pending_card)
    }

    pub fn catalog_record_local_install_approval(
        &self,
        write: &InstallApprovalWrite,
        digest: &str,
        outcome: &Value,
        now: i64,
    ) -> Result<(), AgentMutationError> {
        self.consent_transaction(|consent| Ok(write.apply(consent.tx, digest, outcome, now)?))
    }
}
