//! Journal-derived state for the fleet's automatic catalog updates.

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::{
    catalog_agent::CatalogPin,
    catalog_install_target::{approval::local_approval_needed, InstallSelection},
    mutations::{append, domain, Action},
    RegistryError, RegistryStore,
};

pub const SWITCH_TABLE: &str = "catalog_auto_updates";
pub const AUDIT_TABLE: &str = "catalog_auto_update_audit";
pub const PROVENANCE_TABLE: &str = "catalog_auto_update_provenance";
pub const TRIED_TABLE: &str = "catalog_auto_update_tried";
pub const SET_OP: &str = "catalog.auto_updates_set";
pub const AUDIT_OP: &str = "catalog.auto_update_audit";
pub const TRIED_OP: &str = "catalog.auto_update_tried";
pub const TABLE_OPS: [(&str, &str); 4] = [
    (SWITCH_TABLE, SET_OP),
    (AUDIT_TABLE, AUDIT_OP),
    (PROVENANCE_TABLE, AUDIT_OP),
    (TRIED_TABLE, TRIED_OP),
];

pub(crate) const V67_AUTO_UPDATES: &str = "
CREATE TABLE catalog_auto_updates (
    id INTEGER PRIMARY KEY CHECK(id=1), on_value INTEGER NOT NULL CHECK(on_value IN (0,1)),
    changed_at_ms INTEGER NOT NULL CHECK(changed_at_ms>=0),
    changed_on TEXT NOT NULL CHECK(length(changed_on)=32 AND changed_on NOT GLOB '*[^0-9a-f]*'),
    log_position INTEGER NOT NULL CHECK(log_position>0)
);
CREATE TABLE catalog_auto_update_audit (
    package TEXT NOT NULL, from_version TEXT, to_version TEXT NOT NULL,
    review_digest TEXT NOT NULL CHECK(length(review_digest)=64 AND review_digest NOT GLOB '*[^0-9a-f]*'),
    computer TEXT NOT NULL CHECK(length(computer)=32 AND computer NOT GLOB '*[^0-9a-f]*'),
    at_ms INTEGER NOT NULL CHECK(at_ms>=0),
    incarnation TEXT NOT NULL,
    offer TEXT NOT NULL, offer_version TEXT NOT NULL,
    pin_digest TEXT NOT NULL, incarnation_digest TEXT NOT NULL,
    PRIMARY KEY(package,review_digest)
) WITHOUT ROWID;
CREATE TABLE catalog_auto_update_provenance (
    package TEXT PRIMARY KEY, review_digest TEXT NOT NULL,
    FOREIGN KEY(package,review_digest) REFERENCES catalog_auto_update_audit(package,review_digest)
) WITHOUT ROWID;
CREATE TABLE catalog_auto_update_tried (
    package TEXT NOT NULL, version TEXT NOT NULL,
    reason TEXT NOT NULL CHECK(reason IN ('activation_failed','removed','rolled_back')),
    computer TEXT CHECK(length(computer)=32 AND computer NOT GLOB '*[^0-9a-f]*'),
    at_ms INTEGER NOT NULL CHECK(at_ms>=0),
    CHECK(reason <> 'activation_failed' OR computer IS NOT NULL),
    PRIMARY KEY(package,version)
) WITHOUT ROWID;
CREATE TABLE catalog_auto_update_offer (
    package TEXT PRIMARY KEY, version TEXT NOT NULL, archive TEXT NOT NULL,
    base TEXT NOT NULL, verdict TEXT NOT NULL
) WITHOUT ROWID;";

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct Setting {
    pub on: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fleet: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub changed_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub changed_on: Option<String>,
    pub log_position: i64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SetRequest {
    pub on: bool,
    pub expect_log_position: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect_fleet: Option<String>,
    pub request_key: String,
}

impl SetRequest {
    pub fn validate(&self) -> Result<(), RegistryError> {
        if self.expect_log_position < 0
            || self.request_key.trim().is_empty()
            || self.request_key.len() > 128
            || self.request_key.chars().any(char::is_control)
        {
            return Err(domain(
                "invalid_request",
                "invalid setting position or request key",
            ));
        }
        Ok(())
    }

    pub fn write_key(&self) -> String {
        format!("auto-updates:{}", self.request_key)
    }

    pub fn check(&self, current: Setting) -> Result<(), RegistryError> {
        self.check_fleet(&current)?;
        if self.expect_log_position != current.log_position {
            return Err(setting_changed(&current));
        }
        Ok(())
    }

    pub fn check_fleet(&self, current: &Setting) -> Result<(), RegistryError> {
        if self.expect_fleet != current.fleet {
            return Err(setting_changed(current));
        }
        Ok(())
    }
}

fn setting_changed(current: &Setting) -> RegistryError {
    RegistryError::Domain {
        code: "setting_changed".into(),
        message: "the automatic updates setting changed".into(),
        detail: Some(json!(current)),
    }
}

pub(crate) fn read(conn: &Connection) -> rusqlite::Result<Setting> {
    let mut setting = conn
        .query_row(
            "SELECT on_value,changed_at_ms,changed_on,log_position FROM catalog_auto_updates WHERE id=1",
            [],
            |r| Ok(Setting {
                on: r.get(0)?,
                changed_at_ms: Some(r.get(1)?),
                changed_on: Some(r.get(2)?),
                 log_position: r.get(3)?,
                 fleet: None,
            }),
        )
        .optional()?
        .unwrap_or_default();
    setting.fleet = crate::hub_store::fleet_identity(conn)?;
    Ok(setting)
}

pub(crate) fn read_current(conn: &Connection, hub_ready: bool) -> Option<Setting> {
    let caught_up = conn
        .query_row(
            "SELECT CASE WHEN hub_log_base IS NULL THEN state='disabled'
             ELSE state='enabled' AND ?1 AND last_applied_position>=last_seen_head END
         FROM identity_log_state WHERE id=1",
            [hub_ready],
            |row| row.get::<_, bool>(0),
        )
        .ok()?;
    if caught_up {
        read(conn).ok()
    } else {
        None
    }
}

pub(crate) fn computer_id(value: &str) -> bool {
    value.len() == 32
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SwitchEntry {
    op: String,
    on: bool,
    changed_at_ms: i64,
    pub(crate) changed_on: String,
    pub(crate) log_position: i64,
}

impl SwitchEntry {
    pub(crate) fn restore(&self, tx: &Transaction<'_>) -> rusqlite::Result<()> {
        if self.op != SET_OP || !computer_id(&self.changed_on) {
            return Err(rusqlite::Error::InvalidParameterName(
                "invalid automatic updates switch".into(),
            ));
        }
        tx.execute(
            "INSERT OR REPLACE INTO catalog_auto_updates VALUES(1,?1,?2,?3,?4)",
            params![
                self.on,
                self.changed_at_ms,
                self.changed_on,
                self.log_position
            ],
        )?;
        Ok(())
    }
}

pub(crate) fn replay(tx: &Transaction<'_>, value: Value) -> rusqlite::Result<()> {
    // A local journal payload wraps the entry; bytes from the shared log are the bare entry.
    let entry: SwitchEntry = serde_json::from_value(value.get("entry").cloned().unwrap_or(value))
        .map_err(crate::shared_entry::decode_error)?;
    entry.restore(tx)
}

impl RegistryStore {
    pub fn catalog_auto_updates(&self) -> Result<Setting, RegistryError> {
        self.read(read)
    }

    pub fn catalog_current_auto_updates(
        &self,
        hub_ready: bool,
    ) -> Result<Option<Setting>, RegistryError> {
        self.read(|conn| Ok(read_current(conn, hub_ready)))
    }

    pub fn probe_catalog_auto_updates(
        &self,
        req: &SetRequest,
    ) -> Result<Option<Vec<u8>>, RegistryError> {
        req.validate()?;
        let cached = self.read(|conn| cached_set(conn, &req.write_key()))?;
        if let Some((payload, reply)) = cached {
            check_set_replay(req, &payload)?;
            return Ok(reply.map(String::into_bytes));
        }
        Ok(None)
    }

    pub fn catalog_auto_update_facts(
        &self,
        pin: &CatalogPin,
        first_party: bool,
    ) -> Result<(bool, bool, Option<String>), RegistryError> {
        self.read(|conn| {
            let published_at = if let Some(digests) = pin.source.catalog() {
                conn.query_row(
                    "SELECT published_at FROM catalog_status WHERE name=?1 AND version=?2
                     AND json_extract(canonical,'$.archive_sha256')=?3 AND json_extract(canonical,'$.publisher_key') IS NOT NULL
                     AND json_extract(canonical,'$.state')='available'",
                    params![pin.name, pin.version, digests.archive_sha256], |row| row.get(0),
                ).optional()?
            } else {
                None
            };
            Ok((local_approval_needed(conn, pin, first_party)?, tried(conn, &pin.name, &pin.version)?, published_at))
        })
    }

    pub fn catalog_save_auto_update_verdict(
        &self,
        offer: &crate::catalog_updates::Offer,
        verdict: Verdict,
    ) -> Result<(), RegistryError> {
        self.review_transaction(|tx| {
            let encoded = serde_json::to_string(&verdict).expect("verdict encodes");
            tx.execute(
                // A consumer check started before the withdrawal can finish after
                // the status transaction has already removed its cached verdict.
                "INSERT OR REPLACE INTO catalog_auto_update_offer
                 SELECT ?1,?2,?3,?4,?5 WHERE NOT EXISTS (
                     SELECT 1 FROM catalog_status WHERE name=?1 AND version=?2
                       AND json_extract(canonical,'$.state')='withdrawn'
                 )",
                params![
                    offer.pin.name,
                    offer.pin.version,
                    archive(&offer.pin),
                    offer.base,
                    encoded
                ],
            )?;
            Ok(())
        })
    }
}

pub(crate) fn clear_withdrawn_offer(
    tx: &Transaction<'_>,
    row: &crate::catalog_trust::CatalogStatus,
) -> rusqlite::Result<()> {
    tx.execute(
        "DELETE FROM catalog_auto_update_offer WHERE package=?1 AND version=?2
           AND json_extract(?3,'$.state')='withdrawn'",
        params![row.name, row.version, row.canonical],
    )?;
    Ok(())
}

fn cached_set(conn: &Connection, key: &str) -> rusqlite::Result<Option<(String, Option<String>)>> {
    conn.query_row(
        "SELECT payload_json,response_json FROM registry_journal WHERE op=?1 AND request_key=?2",
        params![SET_OP, key],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .optional()
}

fn check_set_replay(req: &SetRequest, payload: &str) -> Result<(), RegistryError> {
    let payload: Value =
        serde_json::from_str(payload).map_err(crate::shared_entry::decode_error)?;
    if payload["arguments"]["on"] != req.on
        || payload["arguments"]["expect_log_position"] != req.expect_log_position
        || payload["arguments"]["expect_fleet"] != json!(req.expect_fleet)
    {
        return Err(domain(
            "request_key_conflict",
            "request key has different automatic updates arguments",
        ));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ManualReason {
    Major,
    TooNew,
    Publisher,
    Asks,
    Picks,
    Needs,
    Removes,
    Tried,
    ReviewIncomplete,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Verdict {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub automatic: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub manual_reason: Option<ManualReason>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub automatic_after_ms: Option<i64>,
}

impl Verdict {
    pub fn manual(reason: ManualReason) -> Self {
        Self {
            manual_reason: Some(reason),
            ..Self::default()
        }
    }
}

fn archive(pin: &CatalogPin) -> &str {
    pin.source
        .catalog()
        .map_or("", |digests| digests.archive_sha256.as_str())
}

pub(crate) fn verdict(
    conn: &Connection,
    offer: &crate::catalog_updates::Offer,
) -> rusqlite::Result<Verdict> {
    if tried(conn, &offer.pin.name, &offer.pin.version)? {
        return Ok(Verdict::manual(ManualReason::Tried));
    }
    let verdict = conn.query_row(
        "SELECT verdict FROM catalog_auto_update_offer WHERE package=?1 AND version=?2 AND archive=?3 AND base=?4",
        params![offer.pin.name, offer.pin.version, archive(&offer.pin), offer.base],
        |r| r.get::<_, String>(0),
    ).optional()?;
    Ok(verdict
        .and_then(|json| serde_json::from_str(&json).ok())
        .unwrap_or_default())
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AutomaticInstall {
    pub switch_position: i64,
    pub switch_fleet: Option<String>,
    pub package: String,
    pub version: String,
    pub review_digest: String,
    pub computer: String,
    pub first_party: std::collections::BTreeSet<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Audit {
    package: String,
    #[serde(rename = "from", skip_serializing_if = "Option::is_none")]
    from_version: Option<String>,
    #[serde(rename = "to")]
    to_version: String,
    review_digest: String,
    pub(crate) computer: String,
    at_ms: i64,
    incarnation: String,
    offer: String,
    offer_version: String,
    pin_digest: String,
    incarnation_digest: String,
}

#[derive(Debug, PartialEq, Serialize)]
pub(crate) struct UpdatedAutomatically {
    version: String,
    at_ms: i64,
    computer: String,
}

pub(crate) fn updated_automatically(
    conn: &Connection,
    pin: &CatalogPin,
    incarnation: &str,
) -> rusqlite::Result<Option<UpdatedAutomatically>> {
    conn.query_row(
        "SELECT a.to_version,a.at_ms,a.computer FROM catalog_auto_update_provenance p
         JOIN catalog_auto_update_audit a USING(package,review_digest)
         WHERE p.package=?1 AND a.to_version=?2 AND a.incarnation=?3",
        params![pin.name, pin.version, incarnation],
        |r| {
            Ok(UpdatedAutomatically {
                version: r.get(0)?,
                at_ms: r.get(1)?,
                computer: r.get(2)?,
            })
        },
    )
    .optional()
}

pub(crate) fn clear_changed_provenance(
    tx: &Transaction<'_>,
    selection: &InstallSelection,
) -> rusqlite::Result<()> {
    let old = crate::catalog_install_target::read(tx)?;
    let changed = changed(&old, selection).map(|(_, pin)| pin.name.as_str());
    let leaving = old.leaving(selection);
    let mut clear = tx.prepare("DELETE FROM catalog_auto_update_provenance WHERE package=?1")?;
    for package in changed.chain(leaving) {
        clear.execute([package])?;
    }
    Ok(())
}

pub fn changed<'a>(
    old: &'a InstallSelection,
    new: &'a InstallSelection,
) -> impl Iterator<Item = (Option<&'a CatalogPin>, &'a CatalogPin)> {
    new.closure.iter().filter_map(move |pin| {
        let held = old.closure.iter().find(|old| old.name == pin.name);
        (!held.is_some_and(|old| old.version == pin.version && old.same_content(pin)))
            .then_some((held, pin))
    })
}

impl AutomaticInstall {
    pub(crate) fn audit(
        &self,
        tx: &Transaction<'_>,
        old: &InstallSelection,
        new: &InstallSelection,
        now: i64,
    ) -> Result<Vec<Audit>, RegistryError> {
        let setting = read(tx)?;
        if !setting.on
            || setting.log_position != self.switch_position
            || setting.fleet != self.switch_fleet
        {
            return Err(domain(
                "setting_changed",
                "automatic updates are no longer authorized by the observed switch",
            ));
        }
        if !computer_id(&self.computer)
            || !entorhinal_catalog::is_hex(&self.review_digest, 64)
            || !old.leaving(new).is_empty()
        {
            return Err(domain("invalid_request", "invalid automatic update"));
        }
        let pin_digest = new.digest()?;
        let incarnation_digest = new.incarnation_digest();
        let mut rows = Vec::new();
        let mut updates_offer = false;
        for (held, pin) in changed(old, new) {
            if pin.source.catalog().is_none()
                || !self.first_party.contains(&pin.name)
                    && (held.is_none() || local_approval_needed(tx, pin, false)?)
            {
                return Err(domain(
                    "publisher_trust_required",
                    "automatic update has an unapproved release",
                ));
            }
            if tried(tx, &pin.name, &pin.version)? {
                return Err(domain(
                    "already_tried",
                    "automatic update contains a release already tried",
                ));
            }
            updates_offer |=
                held.is_some() && self.package == pin.name && self.version == pin.version;
            rows.push(Audit {
                package: pin.name.clone(),
                from_version: held.map(|held| held.version.clone()),
                to_version: pin.version.clone(),
                review_digest: self.review_digest.clone(),
                computer: self.computer.clone(),
                at_ms: now,
                incarnation: new.incarnation(&pin.name).into(),
                offer: self.package.clone(),
                offer_version: self.version.clone(),
                pin_digest: pin_digest.clone(),
                incarnation_digest: incarnation_digest.clone(),
            });
        }
        if !updates_offer {
            return Err(crate::catalog_install_target::stale_confirmation());
        }
        Ok(rows)
    }
}

impl Audit {
    pub(crate) fn restore(
        &self,
        tx: &Transaction<'_>,
        selection: &InstallSelection,
    ) -> rusqlite::Result<()> {
        if !selection
            .closure
            .iter()
            .any(|pin| pin.name == self.package && pin.version == self.to_version)
            || selection.incarnation(&self.package) != self.incarnation
            || !selection
                .closure
                .iter()
                .any(|pin| pin.name == self.offer && pin.version == self.offer_version)
            || selection.digest()? != self.pin_digest
            || selection.incarnation_digest() != self.incarnation_digest
        {
            return Err(rusqlite::Error::InvalidParameterName(
                "automatic audit does not match the install".into(),
            ));
        }
        tx.execute(
            "INSERT INTO catalog_auto_update_audit VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
            params![
                self.package,
                self.from_version,
                self.to_version,
                self.review_digest,
                self.computer,
                self.at_ms,
                self.incarnation,
                self.offer,
                self.offer_version,
                self.pin_digest,
                self.incarnation_digest
            ],
        )?;
        tx.execute(
            "INSERT OR REPLACE INTO catalog_auto_update_provenance VALUES(?1,?2)",
            params![self.package, self.review_digest],
        )?;
        Ok(())
    }
}

pub(crate) fn tried(conn: &Connection, package: &str, version: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM catalog_auto_update_tried WHERE package=?1 AND version=?2)",
        params![package, version],
        |r| r.get(0),
    )
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Tried {
    package: String,
    version: String,
    reason: TriedReason,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) computer: Option<String>,
    at_ms: i64,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum TriedReason {
    ActivationFailed,
    Removed,
    RolledBack,
}

impl Tried {
    pub(crate) fn restore(&self, tx: &Transaction<'_>) -> rusqlite::Result<()> {
        let reason = match self.reason {
            TriedReason::ActivationFailed => "activation_failed",
            TriedReason::Removed => "removed",
            TriedReason::RolledBack => "rolled_back",
        };
        tx.execute(
            "INSERT INTO catalog_auto_update_tried VALUES(?1,?2,?3,?4,?5)
             ON CONFLICT(package,version) DO UPDATE SET
               reason=excluded.reason, computer=excluded.computer, at_ms=excluded.at_ms
             WHERE excluded.reason <> 'activation_failed'",
            params![
                self.package,
                self.version,
                reason,
                self.computer,
                self.at_ms
            ],
        )?;
        Ok(())
    }
}

fn markers(
    conn: &Connection,
    selection: &InstallSelection,
    package: &str,
    version: &str,
    reason: TriedReason,
    computer: Option<&str>,
    now: i64,
) -> rusqlite::Result<Vec<Tried>> {
    let owners = conn
        .prepare(
            "SELECT a.offer,a.offer_version FROM catalog_auto_update_provenance p
         JOIN catalog_auto_update_audit a USING(package,review_digest)
         WHERE p.package=?1 AND a.to_version=?2 AND a.incarnation=?3",
        )?
        .query_map(
            params![package, version, selection.incarnation(package)],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?
        .collect::<rusqlite::Result<std::collections::BTreeSet<(String, String)>>>()?;
    let mut releases = owners;
    let manual = !matches!(reason, TriedReason::ActivationFailed);
    if manual || !releases.is_empty() {
        releases.insert((package.into(), version.into()));
    }
    let mut rows = Vec::new();
    for (package, version) in releases {
        if manual || !tried(conn, &package, &version)? {
            rows.push(Tried {
                package,
                version,
                reason,
                computer: computer.map(str::to_owned),
                at_ms: now,
            });
        }
    }
    Ok(rows)
}

pub(crate) fn disengaged(
    conn: &Connection,
    old: &InstallSelection,
    new: &InstallSelection,
    now: i64,
) -> Result<Vec<Tried>, RegistryError> {
    let mut rows = Vec::new();
    let computer: Option<String> = conn.query_row(
        "SELECT CASE WHEN hub_log_base IS NULL
             THEN COALESCE((SELECT machine_id FROM store_origin), (SELECT changed_on FROM catalog_auto_updates))
             ELSE (SELECT self_author FROM self_identity WHERE id=1)
         END FROM identity_log_state WHERE id=1",
        [], |r| r.get(0),
    )?;
    for held in &old.closure {
        let reason = match new.closure.iter().find(|next| next.name == held.name) {
            None => TriedReason::Removed,
            Some(next)
                if next
                    .version
                    .parse::<entorhinal_catalog::semver::Version>()
                    .ok()
                    .zip(
                        held.version
                            .parse::<entorhinal_catalog::semver::Version>()
                            .ok(),
                    )
                    .is_some_and(|(next, held)| next < held) =>
            {
                TriedReason::RolledBack
            }
            _ => continue,
        };
        rows.extend(markers(
            conn,
            old,
            &held.name,
            &held.version,
            reason,
            computer.as_deref().filter(|id| computer_id(id)),
            now,
        )?);
    }
    Ok(dedup(rows))
}

fn dedup(mut rows: Vec<Tried>) -> Vec<Tried> {
    rows.sort_by(|a, b| (&a.package, &a.version).cmp(&(&b.package, &b.version)));
    rows.dedup_by(|a, b| a.package == b.package && a.version == b.version);
    rows
}

#[derive(Clone, Debug)]
pub struct FailedActivation {
    pub pin_digest: String,
    pub incarnation_digest: String,
    pub packages: std::collections::BTreeSet<(String, Option<String>)>,
    pub computer: String,
}

impl FailedActivation {
    fn matches(&self, name: &str, version: &str) -> bool {
        self.packages.is_empty()
            || self.packages.iter().any(|(reported, exact)| {
                reported == name && exact.as_ref().is_none_or(|exact| exact == version)
            })
    }

    fn historical_markers(&self, conn: &Connection, now: i64) -> rusqlite::Result<Vec<Tried>> {
        // The generation may lose a race with a shared edit. Its digests
        // still identify precisely the automatic change that failed.
        let mut query = conn.prepare(
            "SELECT package,to_version,offer,offer_version FROM catalog_auto_update_audit
             WHERE pin_digest=?1 AND incarnation_digest=?2",
        )?;
        let rows = query.query_map(params![self.pin_digest, self.incarnation_digest], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?;
        let mut markers = Vec::new();
        for row in rows {
            let (package, version, offer, offer_version) = row?;
            if self.matches(&package, &version) {
                for (package, version) in [(package, version), (offer, offer_version)] {
                    if !tried(conn, &package, &version)? {
                        markers.push(Tried {
                            package,
                            version,
                            reason: TriedReason::ActivationFailed,
                            computer: Some(self.computer.clone()),
                            at_ms: now,
                        });
                    }
                }
            }
        }
        Ok(dedup(markers))
    }

    fn markers(&self, conn: &Connection, now: i64) -> Result<Vec<Tried>, RegistryError> {
        let selection = crate::catalog_install_target::read(conn)?;
        if selection.digest()? != self.pin_digest
            || selection.incarnation_digest() != self.incarnation_digest
        {
            return Ok(self.historical_markers(conn, now)?);
        }
        let active = conn.query_row(
            "SELECT closure FROM catalog_generation WHERE target='install' AND state IN ('active','degraded') ORDER BY created_at_ms DESC,generation_id DESC LIMIT 1",
            [], |r| r.get::<_, String>(0),
        ).optional()?;
        let active: Vec<CatalogPin> = active
            .map(|text| serde_json::from_str(&text).map_err(crate::shared_entry::decode_error))
            .transpose()?
            .unwrap_or_default();
        let mut rows = Vec::new();
        for pin in &selection.closure {
            if !self.matches(&pin.name, &pin.version)
                || active.iter().any(|old| {
                    old.name == pin.name && old.version == pin.version && old.same_content(pin)
                })
            {
                continue;
            }
            // A nameless refusal can identify only the automatic change that
            // wrote this selection, not older changes still waiting to activate.
            if self.packages.is_empty() && !conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM catalog_auto_update_audit WHERE package=?1 AND to_version=?2 AND pin_digest=?3 AND incarnation_digest=?4)",
                params![pin.name, pin.version, self.pin_digest, self.incarnation_digest], |row| row.get::<_, bool>(0),
            )? {
                continue;
            }
            rows.extend(markers(
                conn,
                &selection,
                &pin.name,
                &pin.version,
                TriedReason::ActivationFailed,
                Some(&self.computer),
                now,
            )?);
        }
        Ok(dedup(rows))
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TriedEntry {
    op: String,
    pub(crate) records: Vec<Tried>,
}

impl TriedEntry {
    pub(crate) fn restore(&self, tx: &Transaction<'_>) -> rusqlite::Result<()> {
        if self.op != TRIED_OP
            || self.records.is_empty()
            || self
                .records
                .iter()
                .any(|row| !matches!(row.reason, TriedReason::ActivationFailed))
        {
            return Err(rusqlite::Error::InvalidParameterName(
                "invalid automatic activation failure".into(),
            ));
        }
        for row in &self.records {
            row.restore(tx)?;
        }
        Ok(())
    }
}

pub(crate) fn replay_tried(tx: &Transaction<'_>, value: Value) -> rusqlite::Result<()> {
    // A local journal payload wraps the entry; bytes from the shared log are the bare entry.
    let entry: TriedEntry = serde_json::from_value(value.get("entry").cloned().unwrap_or(value))
        .map_err(crate::shared_entry::decode_error)?;
    entry.restore(tx)
}

impl RegistryStore {
    pub fn catalog_has_automatic_activation_failure(
        &self,
        failure: &FailedActivation,
    ) -> Result<bool, RegistryError> {
        // A read-only probe; recompute the tried markers at the actual write.
        self.read(|conn| {
            failure
                .markers(conn, 0)
                .map(|rows| !rows.is_empty())
                .map_err(crate::user_profile::sql_error)
        })
    }
}

impl crate::JournalWriter<'_> {
    pub fn catalog_record_automatic_activation_failure(
        &self,
        failure: &FailedActivation,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        self.mutation(TRIED_OP, None, |tx| {
            let records = failure.markers(tx, now)?;
            if records.is_empty() {
                return Ok(Action {
                    changed: false,
                    seq: None,
                    value: json!({"noop":true}),
                    payload: json!({}),
                });
            }
            let entry = TriedEntry {
                op: TRIED_OP.into(),
                records,
            };
            entry.restore(tx)?;
            let payload = json!({"entry":entry});
            let seq = append(tx, TRIED_OP, &payload, "catalog", None, now, self.principal)?;
            Ok(Action {
                changed: true,
                seq: Some(seq),
                value: json!({"noop":false}),
                payload,
            })
        })
    }
}

impl crate::JournalWriter<'_> {
    pub fn set_catalog_auto_updates(
        &self,
        req: &SetRequest,
        computer: &str,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        req.validate()?;
        if !computer_id(computer) {
            return Err(domain(
                "hub_not_ready",
                "the local computer id is unavailable",
            ));
        }
        let key = req.write_key();
        self.mutation_checked(SET_OP, Some(&key), |tx| {
            if let Some((payload, _)) = cached_set(tx, &key).map_err(RegistryError::from)? {
                check_set_replay(req, &payload)?;
            }
            req.check_fleet(&read(tx)?)
        }, |tx| -> Result<Action, RegistryError> {
            req.check(read(tx)?)?;
            let fleet_position: Option<i64> = tx.query_row(
                "SELECT CASE WHEN hub_log_base IS NOT NULL THEN last_applied_position+1 END FROM identity_log_state WHERE id=1",
                [], |r| r.get(0),
            )?;
            let seq = append(tx, SET_OP, &json!({}), "person", Some(&key), now, self.principal)?;
            let entry = SwitchEntry {
                op: SET_OP.into(), on: req.on, changed_at_ms: now,
                changed_on: computer.into(), log_position: fleet_position.unwrap_or(seq),
            };
            entry.restore(tx)?;
            let payload = json!({"entry":entry,"arguments":req});
            tx.execute("UPDATE registry_journal SET payload_json=?1 WHERE seq=?2", params![payload.to_string(), seq])?;
            Ok(Action { changed: true, seq: Some(seq), value: json!(read(tx)?), payload })
        })
    }
}
