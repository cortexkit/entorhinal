//! Shared computer-wide pins and their machine-local catalog generation.
use crate::agent::consent::{ConsentRequest, RequestState};
use crate::agent::AgentMutationError;
use crate::catalog::{store_error, CatalogWriteError};
use crate::catalog_agent::{
    approve_saved_review, blocked_status, publisher_facts, read_generation, step_generation,
    validate_pins, CatalogGeneration, CatalogPin, CatalogReviewApproval, PreparedPlan,
};
use crate::{JournalWriter, RegistryError, RegistryStore};
use entorhinal_catalog::{jcs, record::MemoryRole, sha256_hex, Kind};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

pub const SET_OP: &str = "catalog.install_target_set";

pub(crate) const V46_CATALOG_INSTALL_REVIEW: &str =
    "ALTER TABLE catalog_install_approval ADD COLUMN card_id TEXT;";

pub(crate) const V47_CATALOG_INSTALL_ABILITY: &str = r#"
ALTER TABLE catalog_install_pin RENAME TO catalog_install_pin_v46;
CREATE TABLE catalog_install_pin(
 name TEXT PRIMARY KEY NOT NULL, version TEXT NOT NULL, kind TEXT NOT NULL CHECK(kind IN ('role','plugin','ability')),
 role TEXT, manifest_sha256 TEXT NOT NULL, archive_sha256 TEXT NOT NULL, publisher_fingerprint TEXT NOT NULL,
 installed_by TEXT NOT NULL CHECK(installed_by IN ('person','agent_request')), card_id TEXT, set_at_ms INTEGER NOT NULL);
INSERT INTO catalog_install_pin SELECT * FROM catalog_install_pin_v46;
DROP TABLE catalog_install_pin_v46;
"#;

pub(crate) const V41_CATALOG_INSTALL_TARGET: &str = r#"
CREATE TABLE catalog_install_pin(
 name TEXT PRIMARY KEY NOT NULL, version TEXT NOT NULL, kind TEXT NOT NULL CHECK(kind IN ('role','plugin')),
 role TEXT, manifest_sha256 TEXT NOT NULL, archive_sha256 TEXT NOT NULL, publisher_fingerprint TEXT NOT NULL,
 installed_by TEXT NOT NULL CHECK(installed_by IN ('person','agent_request')), card_id TEXT, set_at_ms INTEGER NOT NULL);
CREATE TABLE catalog_install_lock(name TEXT PRIMARY KEY NOT NULL, pin TEXT NOT NULL);
CREATE TABLE catalog_install_approval(pin_digest TEXT PRIMARY KEY NOT NULL);
ALTER TABLE catalog_generation RENAME TO catalog_agent_generation_v40;
DROP INDEX catalog_one_active;
ALTER TABLE catalog_prepared RENAME TO catalog_prepared_v40;
ALTER TABLE catalog_plan RENAME TO catalog_plan_v40;
CREATE TABLE catalog_plan(plan_id TEXT PRIMARY KEY, agent_id TEXT NOT NULL,
 operation TEXT NOT NULL CHECK(operation IN ('install','upgrade','remove')), spec TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('pending','ready','failed')), closure TEXT, refusal TEXT,
  base_pin_digest TEXT NOT NULL, status_snapshot TEXT, created_at_ms INTEGER NOT NULL, ready_at_ms INTEGER);
INSERT INTO catalog_plan SELECT * FROM catalog_plan_v40;
CREATE TABLE catalog_prepared(plan_id TEXT PRIMARY KEY REFERENCES catalog_plan(plan_id), detail TEXT NOT NULL);
INSERT INTO catalog_prepared SELECT * FROM catalog_prepared_v40;
CREATE TABLE catalog_generation(
 generation_id TEXT PRIMARY KEY, agent_id TEXT, plan_id TEXT UNIQUE REFERENCES catalog_plan(plan_id),
 state TEXT NOT NULL CHECK(state IN ('installed','approved','ready','active','degraded','superseded')),
 closure TEXT NOT NULL, pin_digest TEXT NOT NULL, created_at_ms INTEGER NOT NULL, activated_at_ms INTEGER, error TEXT,
 publisher_facts TEXT NOT NULL DEFAULT '[]', installed_by TEXT CHECK(installed_by IN ('agent_request','grant','person')),
 card_id TEXT CHECK(card_id IS NULL OR (installed_by IS NOT NULL AND installed_by IN ('agent_request','person'))),
 target TEXT NOT NULL DEFAULT 'agent' CHECK(target IN ('agent','install')), install_pins TEXT,
 CHECK((target='agent' AND agent_id IS NOT NULL AND plan_id IS NOT NULL AND install_pins IS NULL) OR
       (target='install' AND agent_id IS NULL AND plan_id IS NULL AND install_pins IS NOT NULL)));
INSERT INTO catalog_generation(generation_id,agent_id,plan_id,state,closure,pin_digest,created_at_ms,
 activated_at_ms,error,publisher_facts,installed_by,card_id)
 SELECT generation_id,agent_id,plan_id,state,closure,pin_digest,created_at_ms,activated_at_ms,error,publisher_facts,
 installed_by,card_id FROM catalog_agent_generation_v40;
DROP TABLE catalog_agent_generation_v40;
DROP TABLE catalog_prepared_v40;
DROP TABLE catalog_plan_v40;
CREATE UNIQUE INDEX catalog_one_active ON catalog_generation(agent_id) WHERE target='agent' AND state='active';
CREATE UNIQUE INDEX catalog_install_one_active ON catalog_generation(target) WHERE target='install' AND state='active';
CREATE UNIQUE INDEX catalog_install_one_ready ON catalog_generation(target) WHERE target='install' AND state='ready';
CREATE TABLE catalog_install_ack(generation_id TEXT NOT NULL REFERENCES catalog_generation(generation_id) ON DELETE CASCADE,
 module_id TEXT NOT NULL, acknowledged INTEGER NOT NULL DEFAULT 0 CHECK(acknowledged IN (0,1)),
 present INTEGER NOT NULL CHECK(present IN (0,1)), PRIMARY KEY(generation_id,module_id));
CREATE TABLE catalog_install_marker(id INTEGER PRIMARY KEY CHECK(id=1), revision INTEGER NOT NULL, error_code TEXT);
INSERT INTO catalog_install_marker VALUES(1,0,NULL);
CREATE TRIGGER catalog_install_generation_insert AFTER INSERT ON catalog_generation WHEN NEW.target='install'
 BEGIN UPDATE catalog_install_marker SET revision=revision+1 WHERE id=1; END;
CREATE TRIGGER catalog_install_generation_update AFTER UPDATE ON catalog_generation WHEN NEW.target='install'
 BEGIN UPDATE catalog_install_marker SET revision=revision+1 WHERE id=1; END;
CREATE TRIGGER catalog_install_generation_delete AFTER DELETE ON catalog_generation WHEN OLD.target='install'
 BEGIN UPDATE catalog_install_marker SET revision=revision+1 WHERE id=1; END;
"#;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InstalledBy {
    Person,
    AgentRequest,
}

impl InstalledBy {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Person => "person",
            Self::AgentRequest => "agent_request",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstallPin {
    pub name: String,
    pub version: String,
    pub kind: Kind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<MemoryRole>,
    pub manifest_sha256: String,
    pub archive_sha256: String,
    pub publisher_fingerprint: String,
    pub installed_by: InstalledBy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub card_id: Option<String>,
    pub set_at_ms: i64,
}

impl InstallPin {
    pub fn exact_pin(&self) -> CatalogPin {
        CatalogPin {
            name: self.name.clone(),
            version: self.version.clone(),
            kind: self.kind,
            role: self.role,
            manifest_sha256: self.manifest_sha256.clone(),
            archive_sha256: self.archive_sha256.clone(),
            publisher_fingerprint: self.publisher_fingerprint.clone(),
            root: true,
            range: Some(format!("={}", self.version)),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstallPinRequest {
    pub request_key: String,
    pub request_digest: String,
    pub base_pin_digest: String,
    pub selection: InstallSelection,
    pub confirmation_stamp: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct InstallPinSet {
    pub op: String,
    pub selection: InstallSelection,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstallSelection {
    pub pins: Vec<InstallPin>,
    pub closure: Vec<CatalogPin>,
}

fn invalid(message: &str) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        message,
    )))
}

pub fn is_root_kind(kind: Kind) -> bool {
    root_kind_name(kind).is_some()
}

fn root_kind_name(kind: Kind) -> Option<&'static str> {
    match kind {
        Kind::Role => Some("role"),
        Kind::Plugin => Some("plugin"),
        Kind::Ability => Some("ability"),
        _ => None,
    }
}

impl InstallSelection {
    pub fn digest(&self) -> rusqlite::Result<String> {
        validate_pins(
            &self
                .pins
                .iter()
                .map(InstallPin::exact_pin)
                .collect::<Vec<_>>(),
        )?;
        validate_pins(&self.closure)?;
        if self.pins.windows(2).any(|p| p[0].name >= p[1].name)
            || self.closure.windows(2).any(|p| p[0].name >= p[1].name)
            || self
                .pins
                .iter()
                .any(|p| !self.closure.contains(&p.exact_pin()))
            || self.closure.iter().filter(|p| p.root).count() != self.pins.len()
            || self.pins.is_empty() != self.closure.is_empty()
            || self.pins.iter().any(|p| {
                !is_root_kind(p.kind)
                    || p.set_at_ms < 0
                    || p.card_id.as_ref().is_some_and(String::is_empty)
            })
        {
            return Err(invalid("invalid computer install pin"));
        }
        Ok(sha256_hex(
            &jcs::to_string(&json!(self)).map_err(|_| invalid("invalid pin JCS"))?,
        ))
    }
}

impl InstallPinSet {
    pub(crate) fn restore(&self, tx: &Transaction<'_>) -> rusqlite::Result<()> {
        if self.op != SET_OP {
            return Err(invalid("invalid computer install pin op"));
        }
        self.selection.digest()?;
        tx.execute("DELETE FROM catalog_install_pin", [])?;
        for p in &self.selection.pins {
            tx.execute(
                "INSERT INTO catalog_install_pin VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
                params![
                    p.name,
                    p.version,
                    root_kind_name(p.kind)
                        .ok_or_else(|| invalid("invalid computer install kind"))?,
                    p.role.map(MemoryRole::as_str),
                    p.manifest_sha256,
                    p.archive_sha256,
                    p.publisher_fingerprint,
                    p.installed_by.as_str(),
                    p.card_id,
                    p.set_at_ms
                ],
            )?;
        }
        tx.execute("DELETE FROM catalog_install_lock", [])?;
        for p in &self.selection.closure {
            tx.execute(
                "INSERT INTO catalog_install_lock VALUES(?1,?2)",
                params![p.name, json!(p).to_string()],
            )?;
        }
        Ok(())
    }
}

fn read_pins(conn: &Connection) -> rusqlite::Result<Vec<InstallPin>> {
    conn.prepare("SELECT name,version,kind,role,manifest_sha256,archive_sha256,publisher_fingerprint,installed_by,card_id,set_at_ms FROM catalog_install_pin ORDER BY name")?
        .query_map([], |r| {
            let role: Option<String> = r.get(3)?;
            Ok(InstallPin {
                name: r.get(0)?, version: r.get(1)?,
                kind: serde_json::from_value(json!(r.get::<_, String>(2)?)).map_err(crate::shared_entry::decode_error)?,
                role: role.map(|role| MemoryRole::parse(&role).ok_or_else(|| invalid("invalid pin role"))).transpose()?,
                manifest_sha256: r.get(4)?, archive_sha256: r.get(5)?, publisher_fingerprint: r.get(6)?,
                installed_by: serde_json::from_value(json!(r.get::<_, String>(7)?)).map_err(crate::shared_entry::decode_error)?,
                card_id: r.get(8)?, set_at_ms: r.get(9)?,
            })
        })?.collect()
}

pub(crate) fn read(conn: &Connection) -> rusqlite::Result<InstallSelection> {
    let closure = conn
        .prepare("SELECT name,pin FROM catalog_install_lock ORDER BY name")?
        .query_map([], |r| {
            let pin: CatalogPin = serde_json::from_str(&r.get::<_, String>(1)?)
                .map_err(crate::shared_entry::decode_error)?;
            if pin.name != r.get::<_, String>(0)? {
                return Err(invalid("computer install lock row name disagrees with pin"));
            }
            Ok(pin)
        })?
        .collect::<rusqlite::Result<_>>()?;
    Ok(InstallSelection {
        pins: read_pins(conn)?,
        closure,
    })
}

impl RegistryStore {
    pub fn catalog_cached_install_request(
        &self,
        key: &str,
        digest: &str,
    ) -> Result<Option<Vec<u8>>, RegistryError> {
        let cached = self.read(|conn| {
            crate::mutations::cached(conn, SET_OP, Some(key))?
                .map(|reply| Ok((reply, saved_request_digest(conn, key)?)))
                .transpose()
        })?;
        match cached {
            Some((reply, saved)) if saved == digest => Ok(Some(reply)),
            Some(_) => Err(conflict()),
            None => Ok(None),
        }
    }

    pub fn catalog_install_revision(&self) -> Result<i64, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT revision FROM catalog_install_marker WHERE id=1",
                [],
                |r| r.get(0),
            )
        })
    }

    pub fn catalog_install_error(&self) -> Result<Option<String>, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT error_code FROM catalog_install_marker WHERE id=1",
                [],
                |r| r.get(0),
            )
        })
    }

    pub fn catalog_set_install_error(&self, code: Option<&str>) -> Result<bool, CatalogWriteError> {
        self.catalog_transaction(|tx| tx.execute("UPDATE catalog_install_marker SET revision=revision+1,error_code=?1 WHERE id=1 AND error_code IS NOT ?1", [code])
            .map(|changed| changed != 0).map_err(store_error))
    }

    pub fn catalog_install_confirmation_stamp(
        &self,
        closure: &[CatalogPin],
    ) -> Result<String, RegistryError> {
        self.read(|conn| confirmation_stamp(conn, closure))
    }

    pub fn catalog_computer_names(&self, boxes: Vec<String>) -> Result<Vec<String>, RegistryError> {
        self.read(|conn| {
            boxes
                .iter()
                .map(|id| {
                    Ok(crate::claim_cache::holder_name(conn, Some(id))?
                        .unwrap_or_else(|| id.clone()))
                })
                .collect()
        })
    }

    pub fn catalog_install_selection(&self) -> Result<InstallSelection, RegistryError> {
        self.read(read)
    }

    pub fn catalog_install_has_local_approval(&self, digest: &str) -> Result<bool, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM catalog_install_approval WHERE pin_digest=?1)",
                [digest],
                |r| r.get(0),
            )
        })
    }

    pub fn catalog_record_local_install_approval(
        &self,
        digest: &str,
    ) -> Result<(), CatalogWriteError> {
        self.catalog_transaction(|tx| {
            if read(tx)
                .map_err(store_error)?
                .digest()
                .map_err(store_error)?
                != digest
            {
                return Err(CatalogWriteError::Refused("operator_approval_stale"));
            }
            tx.execute(
                "INSERT OR IGNORE INTO catalog_install_approval(pin_digest) VALUES(?1)",
                [digest],
            )
            .map_err(store_error)?;
            Ok(())
        })
    }

    pub fn catalog_install_approval_card(
        &self,
        digest: &str,
    ) -> Result<Option<String>, RegistryError> {
        self.read(|conn| approval_card(conn, digest))
    }

    pub fn catalog_approve_install_review(
        &self,
        digest: &str,
        request: &ConsentRequest,
        approval: CatalogReviewApproval,
        outcome: &Value,
        now: i64,
    ) -> Result<(), AgentMutationError> {
        self.consent_transaction(|consent| {
            let tx = consent.tx;
            if read(tx)?.digest()? != digest {
                return Err(AgentMutationError::new(
                    "operator_approval_stale",
                    "computer install pins changed before recording approval",
                ));
            }
            let card = approval.id.clone();
            approve_saved_review(tx, request, approval, now)?;
            tx.execute(
                "INSERT INTO catalog_install_approval(pin_digest,card_id) VALUES(?1,?2)
                 ON CONFLICT(pin_digest) DO UPDATE SET card_id=excluded.card_id",
                params![digest, card],
            )?;
            consent.finish_request(
                &request.identity,
                &request.args_digest,
                RequestState::Applied,
                outcome,
            )
        })
    }
}

fn approval_card(conn: &Connection, digest: &str) -> rusqlite::Result<Option<String>> {
    Ok(conn
        .query_row(
            "SELECT card_id FROM catalog_install_approval WHERE pin_digest=?1",
            [digest],
            |r| r.get(0),
        )
        .optional()?
        .flatten())
}

impl JournalWriter<'_> {
    pub fn catalog_set_install_pins(
        &self,
        req: InstallPinRequest,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        self.mutation_checked(
            SET_OP,
            Some(&req.request_key),
            |tx| {
                if saved_request_digest(tx, &req.request_key)? != req.request_digest {
                    return Err(conflict());
                }
                Ok(())
            },
            |tx| {
                let old = read(tx)?;
                if old.digest()? != req.base_pin_digest
                    || confirmation_stamp(tx, &req.selection.closure)? != req.confirmation_stamp
                    || blocked_status(tx, &req.selection.closure)?.is_some()
                {
                    return Err(RegistryError::Domain {
                        code: "operator_approval_stale".into(),
                        message: "computer install pins changed before confirmation".into(),
                        detail: None,
                    });
                }
                let pin_digest = req.selection.digest()?;
                let value = json!({"pin_digest":pin_digest});
                if old == req.selection {
                    return Ok(crate::mutations::Action {
                        seq: None,
                        changed: false,
                        value,
                        payload: json!({}),
                    });
                }
                let entry = InstallPinSet {
                    op: SET_OP.into(),
                    selection: req.selection,
                };
                let payload = json!({"entry":entry,"request_digest":req.request_digest});
                let seq = crate::mutations::append(
                    tx,
                    SET_OP,
                    &payload,
                    "catalog",
                    Some(&req.request_key),
                    now,
                    self.principal,
                )?;
                entry.restore(tx)?;
                Ok(crate::mutations::Action {
                    seq: Some(seq),
                    changed: true,
                    value,
                    payload,
                })
            },
        )
    }
}

fn saved_request_digest(conn: &Connection, key: &str) -> rusqlite::Result<String> {
    conn.query_row("SELECT json_extract(payload_json,'$.request_digest') FROM registry_journal WHERE op=?1 AND request_key=?2", params![SET_OP,key], |r| r.get(0))
}

fn conflict() -> RegistryError {
    crate::mutations::domain(
        "request_key_conflict",
        "request_key already names a different computer install change",
    )
}

fn confirmation_stamp(conn: &Connection, closure: &[CatalogPin]) -> rusqlite::Result<String> {
    let statuses = crate::catalog_agent::status_snapshot(conn, closure)?;
    let registries = crate::catalog::read_registries(conn)?;
    let identities: Vec<_> = registries
        .iter()
        .map(|registry| (&registry.incarnation, registry))
        .collect();
    Ok(sha256_hex(json!([statuses, identities]).to_string()))
}

pub(crate) fn validate_snapshot_row(row: &crate::shared_entry::SharedRow) -> rusqlite::Result<()> {
    let _: InstallPin =
        serde_json::from_value(json!(row)).map_err(crate::shared_entry::decode_error)?;
    Ok(())
}

pub(crate) fn replay(tx: &Transaction<'_>, value: Value) -> rusqlite::Result<()> {
    let entry: InstallPinSet = serde_json::from_value(value.get("entry").cloned().unwrap_or(value))
        .map_err(crate::shared_entry::decode_error)?;
    entry.restore(tx)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InstallGenerationFacts {
    pub pins: Vec<InstallPin>,
    pub dependency_of: BTreeMap<String, Vec<String>>,
}

fn read_install_generation(conn: &Connection, id: &str) -> rusqlite::Result<CatalogGeneration> {
    conn.query_row(
        "SELECT 1 FROM catalog_generation WHERE generation_id=?1 AND target='install'",
        [id],
        |_| Ok(()),
    )?;
    read_generation(conn, id)
}

impl RegistryStore {
    pub fn catalog_install_generations(
        &self,
    ) -> Result<Vec<(CatalogGeneration, InstallGenerationFacts)>, RegistryError> {
        self.read(|conn| {
            let rows = conn.prepare("SELECT generation_id,install_pins FROM catalog_generation WHERE target='install' AND state IN ('active','degraded','ready') ORDER BY created_at_ms,generation_id")?
                .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            rows.into_iter().map(|(id, facts)| {
                Ok((read_generation(conn, &id)?, serde_json::from_str(&facts).map_err(crate::shared_entry::decode_error)?))
            }).collect()
        })
    }

    pub fn catalog_ready_install_generation(
        &self,
        generation: &str,
        expected_digest: &str,
        dependency_of: BTreeMap<String, Vec<String>>,
        detail: &PreparedPlan,
        consumers: BTreeSet<String>,
        now: i64,
    ) -> Result<CatalogGeneration, CatalogWriteError> {
        self.catalog_transaction(|tx| {
            let selection = read(tx).map_err(store_error)?;
            if selection.digest().map_err(store_error)? != expected_digest {
                return Err(CatalogWriteError::Refused("plan_stale"));
            }
            let closure: Vec<_> = detail.packages.iter().map(|p| p.pin.clone()).collect();
            if closure != selection.closure {
                return Err(CatalogWriteError::Refused("plan_stale"));
            }
            if blocked_status(tx, &closure).map_err(store_error)?.is_some() {
                return Err(CatalogWriteError::Refused("activation_blocked"));
            }
            let facts = publisher_facts(&closure, Some(detail));
            let install_facts = InstallGenerationFacts { pins: selection.pins, dependency_of };
            let card_id = approval_card(tx, expected_digest).map_err(store_error)?;
            tx.execute("INSERT INTO catalog_generation(generation_id,target,state,closure,pin_digest,created_at_ms,publisher_facts,install_pins,installed_by,card_id) VALUES(?1,'install','approved',?2,?3,?4,?5,?6,?7,?8)",
                params![generation,json!(closure).to_string(),expected_digest,now,json!(facts).to_string(),json!(install_facts).to_string(),card_id.as_ref().map(|_| InstalledBy::Person.as_str()),card_id]).map_err(store_error)?;
            // A consumer of a removed kind must also render and acknowledge the
            // replacement, even when it receives no packages in the new closure.
            tx.execute("INSERT INTO catalog_install_ack(generation_id,module_id,present)
                SELECT DISTINCT ?1,a.module_id,0 FROM catalog_install_ack a JOIN catalog_generation g USING(generation_id)
                WHERE g.target='install' AND g.state IN ('active','degraded','ready')
                  AND (a.present=1 OR (g.state='ready' AND a.acknowledged=0))", [generation]).map_err(store_error)?;
            for consumer in consumers {
                tx.execute("INSERT INTO catalog_install_ack(generation_id,module_id,present) VALUES(?1,?2,1) ON CONFLICT DO UPDATE SET present=1", params![generation,consumer]).map_err(store_error)?;
            }
            tx.execute("UPDATE catalog_generation SET state='superseded' WHERE target='install' AND state='ready'", []).map_err(store_error)?;
            let approved = read_install_generation(tx, generation).map_err(store_error)?;
            let ready = step_generation(tx, &approved, None, "ready", None, now)?;
            finish_install_activation(tx, ready, now)
        })
    }

    pub fn catalog_ack_install_generation(
        &self,
        id: &str,
        module: &str,
        now: i64,
    ) -> Result<CatalogGeneration, CatalogWriteError> {
        self.catalog_transaction(|tx| {
            let generation = read_install_generation(tx, id).map_err(store_error)?;
            let ack = tx.execute("UPDATE catalog_install_ack SET acknowledged=1 WHERE generation_id=?1 AND module_id=?2 AND acknowledged=0", params![id,module]).map_err(store_error)?;
            if ack == 0 {
                let admitted = tx.query_row("SELECT EXISTS(SELECT 1 FROM catalog_install_ack WHERE generation_id=?1 AND module_id=?2)",params![id,module],|row| row.get::<_,bool>(0)).map_err(store_error)?;
                if !admitted {
                    return Err(CatalogWriteError::Refused("caller_forbidden"));
                }
            }
            if matches!(generation.state.as_str(), "active" | "degraded") && ack == 0 {
                return Ok(generation);
            }
            if generation.state != "ready" {
                return Err(CatalogWriteError::Refused("invalid_transition"));
            }
            if generation.pin_digest != read(tx).map_err(store_error)?.digest().map_err(store_error)? {
                return Err(CatalogWriteError::Refused("plan_stale"));
            }
            finish_install_activation(tx, generation, now)
        })
    }
}

fn finish_install_activation(
    tx: &Transaction<'_>,
    generation: CatalogGeneration,
    now: i64,
) -> Result<CatalogGeneration, CatalogWriteError> {
    let remaining: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM catalog_install_ack WHERE generation_id=?1 AND acknowledged=0)", [&generation.generation_id], |r| r.get(0)).map_err(store_error)?;
    if remaining {
        return Ok(generation);
    }
    if blocked_status(tx, &generation.closure)
        .map_err(store_error)?
        .is_some()
    {
        return Err(CatalogWriteError::Refused("activation_blocked"));
    }
    step_generation(tx, &generation, None, "active", None, now)
}
