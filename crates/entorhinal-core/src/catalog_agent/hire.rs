use super::{
    blocked_status, current_digest, params, pin_digest, review, status_snapshot, validate_pins,
    CatalogReview, CatalogReviewApproval, CatalogSpec, Kind, PreparedPlan, RegistryError,
    RegistryStore,
};
use crate::agent::consent::{self, ConsentRequest, ConsentWrite, RequestIdentity, RequestState};
use crate::agent::{load_row, require_workspace, valid_agent_id, AgentMutationError};
use crate::mutations::domain;
use entorhinal_catalog::{jcs, sha256_hex};
use rusqlite::{Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub const HIRE_PREPARE: &str = "catalog.hire_prepare";
pub const HIRE_INSTALL: &str = "catalog.hire_install";

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HirePersona {
    pub name: String,
    pub version: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HireAlready {
    pub persona: HirePersona,
}

fn check_persona(conn: &Connection, persona: &HirePersona) -> Result<(), RegistryError> {
    let selection = crate::catalog_install_target::read(conn)?;
    let pin = selection
        .closure
        .iter()
        .find(|pin| pin.name == persona.name)
        .ok_or_else(|| RegistryError::Domain {
            code: "package_not_installed".into(),
            message: "the hire persona is not installed".into(),
            detail: Some(json!({"packages":[persona.name]})),
        })?;
    if pin.version != persona.version {
        return Err(RegistryError::Domain {
            code: "pin_conflict".into(),
            message: "catalog resolution refused".into(),
            detail: Some(
                json!({"code":"pin_conflict","package":pin.name,"pinned_version":pin.version,
                "range":format!("={}",persona.version),"requested_by":"(root)"}),
            ),
        });
    }
    if pin.kind != Kind::Persona {
        return Err(domain(
            "kind_not_allowed",
            "a catalog hire requires a persona",
        ));
    }
    Ok(())
}

pub(crate) const V44_CATALOG_HIRE: &str = r#"
CREATE UNIQUE INDEX catalog_hire_request ON consent_request(tool, request_key)
    WHERE tool IN ('catalog.hire_prepare','catalog.hire_install');
DROP TRIGGER catalog_install_generation_insert;
DROP TRIGGER catalog_install_generation_update;
DROP TRIGGER catalog_install_generation_delete;
DROP INDEX catalog_one_active;
DROP INDEX catalog_install_one_active;
DROP INDEX catalog_install_one_ready;
ALTER TABLE catalog_install_ack RENAME TO catalog_install_ack_v43;
ALTER TABLE catalog_generation RENAME TO catalog_generation_v43;
CREATE TABLE catalog_generation(
 generation_id TEXT PRIMARY KEY, agent_id TEXT, plan_id TEXT UNIQUE REFERENCES catalog_plan(plan_id),
 state TEXT NOT NULL CHECK(state IN ('installed','approved','ready','active','degraded','superseded')),
 closure TEXT NOT NULL, pin_digest TEXT NOT NULL, created_at_ms INTEGER NOT NULL, activated_at_ms INTEGER, error TEXT,
 publisher_facts TEXT NOT NULL DEFAULT '[]', installed_by TEXT CHECK(installed_by IN ('agent_request','grant','person','hire')),
 card_id TEXT CHECK(card_id IS NULL OR (installed_by IS NOT NULL AND installed_by IN ('agent_request','person','hire'))),
 target TEXT NOT NULL DEFAULT 'agent' CHECK(target IN ('agent','install')), install_pins TEXT,
 CHECK((target='agent' AND agent_id IS NOT NULL AND plan_id IS NOT NULL AND install_pins IS NULL) OR
       (target='install' AND agent_id IS NULL AND plan_id IS NULL AND install_pins IS NOT NULL)));
INSERT INTO catalog_generation SELECT * FROM catalog_generation_v43;
CREATE TABLE catalog_install_ack(generation_id TEXT NOT NULL REFERENCES catalog_generation(generation_id) ON DELETE CASCADE,
 module_id TEXT NOT NULL, acknowledged INTEGER NOT NULL DEFAULT 0 CHECK(acknowledged IN (0,1)),
 present INTEGER NOT NULL CHECK(present IN (0,1)), PRIMARY KEY(generation_id,module_id));
INSERT INTO catalog_install_ack SELECT * FROM catalog_install_ack_v43;
DROP TABLE catalog_install_ack_v43;
DROP TABLE catalog_generation_v43;
CREATE UNIQUE INDEX catalog_one_active ON catalog_generation(agent_id) WHERE target='agent' AND state='active';
CREATE UNIQUE INDEX catalog_install_one_active ON catalog_generation(target) WHERE target='install' AND state='active';
CREATE UNIQUE INDEX catalog_install_one_ready ON catalog_generation(target) WHERE target='install' AND state='ready';
CREATE TRIGGER catalog_install_generation_insert AFTER INSERT ON catalog_generation WHEN NEW.target='install'
 BEGIN UPDATE catalog_install_marker SET revision=revision+1 WHERE id=1; END;
CREATE TRIGGER catalog_install_generation_update AFTER UPDATE ON catalog_generation WHEN NEW.target='install'
 BEGIN UPDATE catalog_install_marker SET revision=revision+1 WHERE id=1; END;
CREATE TRIGGER catalog_install_generation_delete AFTER DELETE ON catalog_generation WHEN OLD.target='install'
 BEGIN UPDATE catalog_install_marker SET revision=revision+1 WHERE id=1; END;
"#;

#[derive(Clone, Debug, Deserialize, Serialize)]
pub enum CatalogHirePlacement {
    #[serde(rename = "project_id")]
    Project(String),
    #[serde(rename = "workspace_id")]
    Workspace(String),
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct CatalogHireSpec {
    pub request_key: String,
    #[serde(flatten)]
    pub placement: CatalogHirePlacement,
    pub package: CatalogSpec,
}

pub struct CatalogHireOffer {
    pub request: ConsentRequest,
    pub spec: CatalogHireSpec,
    pub review: CatalogReview,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogHireInstall {
    pub review_id: String,
    pub review_digest: String,
    pub selections: Option<Value>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    ask_id: Option<String>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    approval: Option<HireApproval>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogHireRequester {
    pub agent_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogHireReviewInstall {
    pub review_id: String,
    pub review_digest: String,
    pub selections: Option<Value>,
    #[serde(default, deserialize_with = "present")]
    pub requested_by: Option<CatalogHireRequester>,
}

impl CatalogHireReviewInstall {
    /// Version 2 has no legacy approval marker. The handler also checks that
    /// the review id names a stored v2 review before staging the hire.
    pub fn matches_shape(install: &Value) -> bool {
        install.get("persona").is_none()
            && (install.get("requested_by").is_some()
                || install.get("ask_id").is_none() && install.get("approval").is_none())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(untagged, deny_unknown_fields)]
enum HireApproval {
    Ask { ask_id: String },
    App { app: bool },
}

fn present<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    de: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(de).map(Some)
}

impl CatalogHireInstall {
    /// An absent ask id here denotes a validated app approval, not a missing approval.
    pub fn ask_id(&self) -> Result<Option<&str>, AgentMutationError> {
        let ask_id = match (&self.ask_id, &self.approval) {
            (Some(id), None) | (None, Some(HireApproval::Ask { ask_id: id })) => id,
            (None, Some(HireApproval::App { app: true })) => return Ok(None),
            (None, Some(HireApproval::App { app: false })) => {
                return Err(AgentMutationError::new(
                    "invalid_request",
                    "install.approval.app must be true",
                ));
            }
            _ => {
                return Err(AgentMutationError::new(
                    "invalid_request",
                    "provide exactly one of install.ask_id or install.approval",
                ));
            }
        };
        if ask_id.trim().is_empty() {
            return Err(AgentMutationError::new(
                "invalid_request",
                "install.ask_id must not be empty",
            ));
        }
        Ok(Some(ask_id))
    }

    pub fn approval(&self) -> CatalogReviewApproval {
        CatalogReviewApproval {
            id: self.review_id.clone(),
            digest: self.review_digest.clone(),
            selections: self.selections.clone(),
            grant_containers: vec![],
        }
    }

    pub fn plan_id(request_key: &str) -> String {
        format!("hire-install:{}", sha256_hex(request_key.as_bytes()))
    }
}

pub fn hire_args_digest(params: &Value) -> Result<String, AgentMutationError> {
    let canonical = jcs::to_string(params)
        .map_err(|_| AgentMutationError::new("invalid_request", "invalid hire arguments"))?;
    Ok(sha256_hex(canonical.as_bytes()))
}

pub(super) fn require_unused_id(
    conn: &Connection,
    agent_id: &str,
) -> Result<(), AgentMutationError> {
    if !valid_agent_id(agent_id) {
        return Err(AgentMutationError::new(
            "invalid_request",
            "invalid agent_id",
        ));
    }
    if load_row(conn, agent_id)?.is_some() {
        return Err(AgentMutationError::new(
            "agent_id_taken",
            "agent_id is already in use",
        ));
    }
    Ok(())
}

fn request_by_key(
    conn: &Connection,
    tool: &str,
    key: &str,
) -> rusqlite::Result<Option<ConsentRequest>> {
    let agent_id = conn
        .query_row(
            "SELECT agent_id FROM consent_request WHERE tool=?1 AND request_key=?2",
            [tool, key],
            |row| row.get::<_, String>(0),
        )
        .optional()?;
    match agent_id {
        Some(agent_id) => consent::load_request(
            conn,
            &RequestIdentity {
                agent_id,
                tool: tool.into(),
                request_key: key.into(),
            },
        ),
        None => Ok(None),
    }
}

impl RegistryStore {
    pub fn catalog_offer_installed_hire(
        &self,
        request: &ConsentRequest,
        persona: &HirePersona,
    ) -> Result<Value, RegistryError> {
        Ok(self.consent_transaction(|tx| {
            require_unused_id(tx.tx, &request.identity.agent_id)?;
            check_persona(tx.tx, persona)?;
            let reply =
                json!({"already":true,"agent_id":request.identity.agent_id,"persona":persona});
            tx.begin_request(request)?;
            tx.finish_request(
                &request.identity,
                &request.args_digest,
                RequestState::Applied,
                &reply,
            )?;
            Ok(reply)
        })?)
    }

    pub fn catalog_stage_fleet_hire(
        &self,
        receipt: &ConsentRequest,
        write: &ConsentWrite,
    ) -> Result<ConsentRequest, RegistryError> {
        Ok(self.consent_transaction(|consent| {
            require_unused_id(consent.tx, &receipt.identity.agent_id)?;
            if write.target["proposal"].is_null() {
                let persona: HirePersona = serde_json::from_value(write.target["persona"].clone())
                    .map_err(crate::shared_entry::decode_error)?;
                check_persona(consent.tx, &persona)?;
            }
            let stored = consent.begin_request(receipt)?;
            consent.save_write_plan(&receipt.identity, write)?;
            Ok(stored)
        })?)
    }

    pub fn catalog_hire_check_id(&self, agent: &str) -> Result<(), RegistryError> {
        self.read(|conn| Ok(require_unused_id(conn, agent)))??;
        Ok(())
    }

    pub fn catalog_hire_check_placement(
        &self,
        placement: &CatalogHirePlacement,
    ) -> Result<(), RegistryError> {
        if let CatalogHirePlacement::Workspace(id) = placement {
            self.read(|conn| Ok(require_workspace(conn, id)))??;
        }
        Ok(())
    }

    pub fn catalog_hire_prepare_request(
        &self,
        key: &str,
    ) -> Result<Option<ConsentRequest>, RegistryError> {
        self.read(|conn| request_by_key(conn, HIRE_PREPARE, key))
    }

    pub fn catalog_hire_install_request(
        &self,
        key: &str,
        digest: &str,
    ) -> Result<Option<ConsentRequest>, RegistryError> {
        let row = self.read(|conn| request_by_key(conn, HIRE_INSTALL, key))?;
        if row.as_ref().is_some_and(|row| row.args_digest != digest) {
            return Err(domain(
                "request_key_conflict",
                "request key has different arguments",
            ));
        }
        Ok(row)
    }

    pub fn catalog_hire_offer(&self, id: &str) -> Result<CatalogHireOffer, RegistryError> {
        let (request, spec) = self
            .read(|conn| {
                let Some(saved) = review::read(conn, id)? else {
                    return Ok(None);
                };
                let Some(spec) = saved.spec()?.hire else {
                    return Ok(None);
                };
                let identity = RequestIdentity {
                    agent_id: saved.agent,
                    tool: HIRE_PREPARE.into(),
                    request_key: spec.request_key.clone(),
                };
                Ok(consent::load_request(conn, &identity)?.map(|request| (request, spec)))
            })?
            .ok_or_else(review::review_expired)?;
        let current = request
            .elicitation_id
            .as_deref()
            .ok_or_else(review::review_expired)?;
        let review = self
            .catalog_review(current)?
            .ok_or_else(review::review_expired)?;
        Ok(CatalogHireOffer {
            request,
            spec,
            review,
        })
    }

    pub fn catalog_prepare_hire_review(
        &self,
        request: &ConsentRequest,
        current: Option<&CatalogReview>,
        spec: &CatalogHireSpec,
        prepared: &PreparedPlan,
        now: i64,
        lifetime_ms: i64,
    ) -> Result<CatalogReview, RegistryError> {
        self.save_catalog_review(
            request,
            current,
            &spec.package.package,
            prepared,
            now,
            lifetime_ms,
            Some(spec.clone()),
            None,
            None,
        )
    }

    /// Freeze the checked closure before the identity write. Replays use this
    /// receipt and plan, not a new consumer check that could strand the hire.
    pub fn catalog_stage_hire(
        &self,
        offer: &CatalogHireOffer,
        key: &str,
        args_digest: String,
        install: &CatalogHireInstall,
        detail: &PreparedPlan,
        now: i64,
    ) -> Result<ConsentRequest, RegistryError> {
        offer.review.check_expiry(now)?;
        let agent = &offer.request.identity.agent_id;
        let package = &offer.spec.package.package;
        let pins: Vec<_> = detail.packages.iter().map(|p| p.pin.clone()).collect();
        validate_pins(&pins)?;
        if !pins
            .iter()
            .any(|pin| pin.root && pin.name == *package && pin.kind == Kind::Persona)
        {
            return Err(domain(
                "kind_not_allowed",
                "a catalog hire requires a persona",
            ));
        }
        let id = CatalogHireInstall::plan_id(key);
        let receipt = ConsentRequest {
            identity: RequestIdentity {
                agent_id: agent.clone(),
                tool: HIRE_INSTALL.into(),
                request_key: key.into(),
            },
            args_digest,
            scope_ref: String::new(),
            scope_epoch: 0,
            created_at_ms: now,
            elicitation_id: Some(offer.review.id.clone()),
            settlement: None,
            state: RequestState::Awaiting,
            outcome: None,
        };
        Ok(self.consent_transaction(|consent| {
            let tx = consent.tx;
            require_unused_id(tx, agent)?;
            if !consent
                .request(&offer.request.identity)?
                .is_some_and(|row| row.elicitation_id.as_deref() == Some(offer.review.id.as_str()))
                || blocked_status(tx, &pins)?.is_some()
            {
                return Err(AgentMutationError::new(
                    "plan_stale",
                    "hire prerequisites changed",
                ));
            }
            let base = current_digest(tx, agent)?;
            if base != pin_digest(&[])? {
                return Err(AgentMutationError::new(
                    "plan_stale",
                    "uncreated Fonso has catalog pins",
                ));
            }
            let receipt = consent.begin_request(&receipt)?;
            review::prepare_approved_review(
                tx,
                &receipt.identity,
                &offer.review.id,
                package,
                detail,
                install.approval(),
                now,
            )?;
            tx.execute(
                "INSERT INTO catalog_plan VALUES(?1,?2,'install',?3,'ready',?4,NULL,?5,?6,?7,?7)",
                params![
                    id,
                    agent,
                    serde_json::to_string(&offer.spec.package).unwrap(),
                    serde_json::to_string(&pins).unwrap(),
                    base,
                    status_snapshot(tx, &pins)?.to_string(),
                    now
                ],
            )?;
            tx.execute(
                "INSERT INTO catalog_prepared VALUES(?1,?2)",
                params![id, serde_json::to_string(detail).unwrap()],
            )?;
            Ok(receipt)
        })?)
    }
}

pub(crate) fn checked_hire_create_id(
    conn: &Connection,
    key: &str,
    digest: &str,
    now: i64,
) -> Result<String, AgentMutationError> {
    let receipt = request_by_key(conn, HIRE_INSTALL, key)?.ok_or_else(|| {
        AgentMutationError::new(
            "caller_forbidden",
            "create with install requires a checked hire",
        )
    })?;
    if receipt.args_digest != digest {
        return Err(AgentMutationError::new(
            "request_key_conflict",
            "request key has different arguments",
        ));
    }
    let agent = receipt.identity.agent_id.clone();
    require_unused_id(conn, &agent)?;
    if let Some(plan) = conn.query_row(
        "SELECT plan_json FROM consent_write_plan WHERE agent_id=?1 AND tool=?2 AND request_key=?3",
        params![agent,HIRE_INSTALL,key], |row| row.get::<_, String>(0),
    ).optional()? {
        let plan: ConsentWrite = serde_json::from_str(&plan).map_err(crate::shared_entry::decode_error)?;
        let persona: HirePersona = serde_json::from_value(plan.target["persona"].clone()).map_err(crate::shared_entry::decode_error)?;
        check_persona(conn, &persona)?;
        return Ok(agent);
    }
    let review_id = receipt.elicitation_id.ok_or_else(review::review_expired)?;
    let saved = review::read(conn, &review_id)?.ok_or_else(review::review_expired)?;
    saved.spec()?.check_expiry(now)?;
    let plan = super::read_plan(conn, &CatalogHireInstall::plan_id(key))?;
    if blocked_status(conn, plan.closure.as_deref().unwrap_or_default())?.is_some() {
        return Err(AgentMutationError::new(
            "plan_stale",
            "hire packages changed after review",
        ));
    }
    Ok(agent)
}
