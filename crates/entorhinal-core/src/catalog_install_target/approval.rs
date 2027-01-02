use super::{read, InstallSelection};
use crate::agent::consent::{
    AuditRow, Authorization, ConsentRequest, ConsentTransaction, RequestState,
};
use crate::agent::AgentMutationError;
use crate::catalog::{store_error, CatalogWriteError};
use crate::catalog_agent::{
    approve_saved_review, read_review_card, CatalogPin, CatalogReviewApproval,
};
use crate::{RegistryError, RegistryStore};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Public key of the offline CortexKit root that certifies publishing keys
/// (Ed25519, key_id d4c16842f73cac77). Every trusted `@cortexkit` release
/// must trace back to this key; replacing it is a release decision.
pub const CORTEXKIT_ROOT: Option<&str> =
    Some("8af2a8e892d79d2aa52981342f0b451ff5fb54c4e3da42389c12691fcb0a9e25");

pub fn uses_cortexkit_root(scope: &str, root: Option<&str>) -> bool {
    scope == "@cortexkit" && root.is_some()
}

pub(crate) fn selected_requires_root(pin: &CatalogPin) -> bool {
    let scope = pin.name.split_once('/').map_or("", |(scope, _)| scope);
    uses_cortexkit_root(scope, CORTEXKIT_ROOT)
}

fn has_local_approval(conn: &Connection, pin: &CatalogPin) -> rusqlite::Result<bool> {
    let Some(d) = pin.source.catalog() else {
        return Ok(false);
    };
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM catalog_install_approval WHERE name=?1 AND version=?2 AND manifest_sha256=?3 AND archive_sha256=?4)",
        params![pin.name, pin.version, d.manifest_sha256, d.archive_sha256], |r| r.get(0),
    )
}

pub(crate) fn local_approval_needed(
    conn: &Connection,
    pin: &CatalogPin,
    root_certified: bool,
) -> rusqlite::Result<bool> {
    Ok(pin.source.catalog().is_some() && !root_certified && !has_local_approval(conn, pin)?)
}

/// Only a presence check on the computer that stores the approval can grant
/// trust for the package identities disclosed in that check.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum InstallApprovalSource {
    ComputerPrompt,
    CardWithComputerPresence,
    CardWithoutComputerPresence,
    DesktopSkipped,
    FedPhone,
    HireAsk,
    NoQuestion,
    Default,
    Automatic,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_request: Option<ConsentRequest>,
}

/// Returns whether any of the packages was not approved before.
fn record_packages(conn: &Connection, packages: &[CatalogPin]) -> rusqlite::Result<bool> {
    let mut added = false;
    for pin in packages {
        let Some(d) = pin.source.catalog() else {
            continue;
        };
        added |= conn.execute(
            "INSERT OR IGNORE INTO catalog_install_approval VALUES(?1,?2,?3,?4)",
            params![pin.name, pin.version, d.manifest_sha256, d.archive_sha256],
        )? != 0;
    }
    Ok(added)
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
    let card = match crate::catalog_agent::read_fleet_install_card(conn, id)? {
        Some(card) => Some(card),
        None => read_review_card(conn, id)?,
    };
    let Some(card) = card else {
        return Ok(true);
    };
    if (card.facts.is_empty() && card.picks.is_none())
        || !selection.closure.iter().any(|pin| {
            pin.name == card.name
                && pin.version == card.version
                && (pin.root || pin.source.github().is_some())
        })
    {
        return Ok(true);
    }
    // The slot is freed when a generation activates. If the active generation
    // already matches the selection, no new one will be built, so a row saved
    // here would never be cleared and would refuse every later review.
    if let Some(active) = active_generation_matches_selection(conn, selection)? {
        finish_activated_proof(conn, &active)?;
        if generation_contains_card_package(conn, &active, &card.name, &card.version)? {
            return Ok(true);
        }
    }
    let changed = conn.execute(
        "INSERT INTO catalog_install_pending_proof VALUES(1,?1,?2,?3) ON CONFLICT(slot) DO UPDATE SET card_id=excluded.card_id WHERE card_id=excluded.card_id",
        params![card.name, card.version, id],
    )?;
    Ok(changed != 0)
}

pub(crate) fn prune_missing_proof(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute("DELETE FROM catalog_install_pending_proof AS p WHERE NOT EXISTS (
         SELECT 1 FROM catalog_install_pin WHERE name=p.name AND version=p.version
         UNION ALL SELECT 1 FROM catalog_install_lock WHERE name=p.name AND json_extract(pin,'$.version')=p.version AND json_extract(pin,'$.source')='github')", [])?;
    Ok(())
}

/// Returns the id of the active generation when it already is the current
/// selection and no newer generation is waiting for its consumers. The install
/// worker builds nothing for such a selection unless the set of packages
/// skipped on this computer changes.
fn active_generation_matches_selection(
    conn: &Connection,
    selection: &InstallSelection,
) -> rusqlite::Result<Option<String>> {
    let generations = super::read_install_generations(conn)?;
    if generations.iter().any(|(g, _)| g.state == "ready") {
        return Ok(None);
    }
    let digest = selection.digest()?;
    let incarnation_digest = selection.incarnation_digest();
    Ok(generations
        .into_iter()
        .find(|(g, facts)| {
            g.pin_digest == digest
                && facts.incarnation_digest.as_deref() == Some(incarnation_digest.as_str())
                && facts.connect_refs == selection.connect_refs
        })
        .map(|(g, _)| g.generation_id))
}

/// Whether the generation settled this package as a selected root or a GitHub
/// skill, either by applying it or by skipping it on this computer.
fn generation_contains_card_package(
    conn: &Connection,
    generation_id: &str,
    name: &str,
    version: &str,
) -> rusqlite::Result<bool> {
    // A held release can still have its old dependency pin even after it was
    // made a selected root. The matching generation settles that root too.
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM (
           SELECT pin.value FROM catalog_generation AS g, json_each(g.closure) AS pin
           WHERE g.generation_id=?1
           UNION ALL
           SELECT pin.value FROM catalog_generation AS g, json_each(g.install_pins,'$.skipped_pins') AS pin
           WHERE g.generation_id=?1
           UNION ALL
           SELECT json_set(pin.value,'$.root',json('true')) FROM catalog_generation AS g,
                  json_each(g.install_pins,'$.pins') AS pin,
                  json_each(g.install_pins,'$.held') AS held
           WHERE g.generation_id=?1 AND held.key=json_extract(pin.value,'$.name'))
         WHERE json_extract(value,'$.name')=?2 AND json_extract(value,'$.version')=?3
           AND (json_extract(value,'$.root') OR json_extract(value,'$.source')='github'))",
        params![generation_id, name, version],
        |r| r.get(0),
    )
}

/// Frees the pending review slot if this activated generation settled the
/// reviewed package. Returns whether a row was removed.
pub(super) fn finish_activated_proof(
    conn: &Connection,
    generation: &str,
) -> rusqlite::Result<bool> {
    let pending: Option<(String, String)> = conn
        .query_row(
            "SELECT name,version FROM catalog_install_pending_proof",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((name, version)) = pending else {
        return Ok(false);
    };
    if !generation_contains_card_package(conn, generation, &name, &version)? {
        return Ok(false);
    }
    Ok(conn.execute("DELETE FROM catalog_install_pending_proof", [])? != 0)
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
    let has_approvals: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM catalog_install_approval_v47)",
        [],
        |r| r.get(0),
    )?;
    if !has_approvals {
        tx.execute_batch("DROP TABLE catalog_install_approval_v47")?;
        return tx.commit();
    }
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
    fn check_tool_request(
        &self,
        conn: &Connection,
    ) -> Result<Option<ConsentRequest>, RegistryError> {
        let Some(request) = &self.tool_request else {
            return Ok(None);
        };
        if !crate::agent::load_row(conn, &request.identity.agent_id)?
            .is_some_and(|agent| agent.status == "live")
        {
            return Err(crate::mutations::domain("gone", "requesting Fonso is gone"));
        }
        let checked =
            crate::agent::consent::load_request(conn, &request.identity)?.ok_or_else(|| {
                crate::mutations::domain("consent_lost", "install request is no longer available")
            })?;
        if checked.args_digest != request.args_digest
            || checked.state != RequestState::Awaiting
            || checked.scope_ref != request.scope_ref
            || checked.scope_epoch != request.scope_epoch
        {
            return Err(crate::mutations::domain(
                "consent_lost",
                "install request is no longer awaiting this approval",
            ));
        }
        Ok(Some(checked))
    }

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
        // The install worker ignores a commit that leaves the marker as it was,
        // so a new approval must move it for the waiting packages to install.
        if self.source.checked_here() && record_packages(tx, &self.packages)? {
            super::advance_marker(tx)?;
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
        if let Some(checked) = self.check_tool_request(tx)? {
            let request = &checked.identity;
            let consent = ConsentTransaction { tx };
            let auth = if matches!(self.source, InstallApprovalSource::NoQuestion) {
                Authorization::AgentRequestsNoQuestion
            } else {
                let answer = checked
                    .settlement
                    .filter(|answer| {
                        answer.state.as_ref() == "answered"
                            && answer.choice.as_deref() == Some("approve_once")
                            && checked.elicitation_id.as_deref()
                                == Some(answer.elicitation_id.as_str())
                    })
                    .ok_or_else(|| {
                        crate::mutations::domain("consent_lost", "install card has no approval")
                    })?;
                if self.source.checked_here()
                    && !answer
                        .picks
                        .as_ref()
                        .is_some_and(|picks| picks.presence.as_deref() == Some("verified"))
                {
                    return Err(crate::mutations::domain(
                        "presence_required",
                        "install card requires this computer's presence check",
                    ));
                }
                if !save_pending_card(tx, &selection, &answer.elicitation_id)? {
                    return Err(crate::mutations::domain(
                        "install_review_pending",
                        "another install review is waiting for activation",
                    ));
                }
                Authorization::Card {
                    id: answer.elicitation_id,
                    answer: "approve_once".into(),
                }
            };
            consent.append_audit(&AuditRow {
                row_id: 0,
                time_ms: now,
                agent_id: request.agent_id.clone(),
                action: "catalog_install".into(),
                target: serde_json::json!({"pin_digest":digest}),
                authorization: auth,
                outcome: outcome.clone(),
            })?;
            consent.finish_request(
                request,
                &checked.args_digest,
                RequestState::Applied,
                outcome,
            )?;
        }
        Ok(())
    }
}

impl RegistryStore {
    pub fn catalog_check_fleet_proposal_request(
        &self,
        approval: &InstallApprovalWrite,
    ) -> Result<(), RegistryError> {
        self.read(|conn| Ok(approval.check_tool_request(conn).map(|_| ())))?
    }

    pub fn catalog_install_has_local_approval(
        &self,
        pin: &CatalogPin,
    ) -> Result<bool, RegistryError> {
        self.read(|conn| has_local_approval(conn, pin))
    }

    pub fn catalog_install_local_approval_needed(
        &self,
        pin: &CatalogPin,
        root_certified: bool,
    ) -> Result<bool, RegistryError> {
        self.read(|conn| local_approval_needed(conn, pin, root_certified))
    }

    /// Check a selected pin before this computer has verified its publisher.
    pub fn catalog_selected_pin_needs_local_approval(
        &self,
        pin: &CatalogPin,
    ) -> Result<bool, RegistryError> {
        self.catalog_install_local_approval_needed(pin, selected_requires_root(pin))
    }

    pub fn catalog_pending_install_card(&self) -> Result<Option<String>, RegistryError> {
        self.read(pending_card)
    }

    /// Frees the pending review slot when the active generation already
    /// contains the reviewed package and matches the current selection. Older
    /// builds could leave such a row behind, and no later activation removes
    /// it. Returns whether a row was removed.
    pub fn catalog_clear_active_pending_proof(&self) -> Result<bool, RegistryError> {
        self.catalog_transaction(|tx| {
            if pending_card(tx).map_err(store_error)?.is_none() {
                return Ok(false);
            }
            let selection = read(tx).map_err(store_error)?;
            let Some(active) =
                active_generation_matches_selection(tx, &selection).map_err(store_error)?
            else {
                return Ok(false);
            };
            let cleared = finish_activated_proof(tx, &active).map_err(store_error)?;
            if cleared {
                super::advance_marker(tx).map_err(store_error)?;
            }
            Ok(cleared)
        })
        .map_err(|error| match error {
            CatalogWriteError::Store(error) => error,
            CatalogWriteError::Refused(code) => {
                crate::mutations::domain(code, "clearing the settled install review was refused")
            }
        })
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

    pub fn catalog_record_fenced_install_noop(
        &self,
        write: &InstallApprovalWrite,
        fence: &crate::catalog_review_v2::ReviewFence,
        outcome: &Value,
        clock: fn() -> i64,
    ) -> Result<(), RegistryError> {
        self.review_transaction(|tx| {
            let now = clock();
            fence.check(tx, now)?;
            let digest = outcome["result"]["pin_digest"].as_str().ok_or_else(|| {
                crate::mutations::domain("record_invalid", "install receipt has no pin digest")
            })?;
            write.apply(tx, digest, outcome, now)?;
            fence.finish(tx, &outcome["result"], now)?;
            Ok(())
        })
    }

    pub fn catalog_record_review_install_approval(
        &self,
        packages: Vec<CatalogPin>,
        fence: &crate::catalog_review_v2::ReviewFence,
        digests: (&str, &str),
        clock: fn() -> i64,
    ) -> Result<Value, RegistryError> {
        self.review_transaction(|tx| {
            let now = clock();
            fence.check(tx, now)?;
            let selection = read(tx)?;
            if selection.digest()? != digests.0 || selection.incarnation_digest() != digests.1 {
                return Err(crate::mutations::domain(
                    "review_changed",
                    "the computer install selection changed before recording approval",
                ));
            }
            for pin in &packages {
                if has_local_approval(tx, pin)? {
                    return Err(crate::mutations::domain(
                        "review_changed",
                        "local package approval changed before the write",
                    ));
                }
            }
            let generation: i64 = tx.query_row(
                "SELECT COALESCE(MAX(seq), 0) FROM registry_journal",
                [],
                |row| row.get(0),
            )?;
            let reply = serde_json::json!({"state":"applied","generation":generation,"pin_digest":digests.0});
            InstallApprovalWrite {
                source: InstallApprovalSource::ComputerPrompt,
                packages,
                review: None,
                tool_request: None,
            }.apply(tx, digests.0, &Value::Null, now)?;
            fence.finish(tx, &reply, now)?;
            Ok(reply)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog_install_target::tests::{pin, replace, selection};
    use crate::mutations::tests::Fixture;

    /// The install worker runs again only after the install revision changes.
    #[test]
    fn a_new_approval_on_this_computer_advances_the_install_revision_once() {
        let f = Fixture::new("install-approval-revision");
        let package = pin("@example/waiting");
        replace(&f.store, selection(vec![package.clone()]), "install");
        let digest = f
            .store
            .catalog_install_selection()
            .unwrap()
            .digest()
            .unwrap();
        let approve = |source| {
            let write = InstallApprovalWrite {
                source,
                packages: vec![package.exact_pin()],
                review: None,
                tool_request: None,
            };
            let before = f.store.catalog_install_revision().unwrap();
            f.store
                .catalog_record_local_install_approval(&write, &digest, &Value::Null, 100)
                .unwrap();
            f.store.catalog_install_revision().unwrap() - before
        };
        assert_eq!(approve(InstallApprovalSource::DesktopSkipped), 0);
        assert_eq!(approve(InstallApprovalSource::ComputerPrompt), 1);
        assert!(f
            .store
            .catalog_install_has_local_approval(&package.exact_pin())
            .unwrap());
        assert_eq!(
            approve(InstallApprovalSource::ComputerPrompt),
            0,
            "approving the same package again changes nothing"
        );
    }
}
