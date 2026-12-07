use super::{
    params, pin_digest, CatalogPin, CatalogPublisherFact, Kind, PreparedPlan, RegistryError,
};
use crate::agent::consent::Authorization;
use crate::catalog_grants::PublisherGrant;
use rusqlite::Transaction;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The machine-local rows (catalog generation, plan state, a new publisher grant)
/// that go with a shared catalog pin write. In hub mode the writer first runs the
/// write in a transaction it rolls back, only to build the entry it appends to
/// the hub log; these rows are kept here and applied on this computer when its
/// own tail applies the accepted entry. Other computers never receive them.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct CatalogGenerationWrite {
    pub(super) plan_id: String,
    pub(super) agent_id: String,
    pub(super) pins: Vec<CatalogPin>,
    pub(super) facts: Vec<CatalogPublisherFact>,
    pub(super) installed_by: String,
    pub(super) card_id: Option<String>,
    pub(super) fast_lane: Vec<(String, String)>,
    pub(super) removal_plan: Option<RemovalPlan>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) publisher_approval: Option<PublisherApproval>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) review_approval: Option<super::review::ReviewApprovalWrite>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct RemovalPlan {
    pub(super) spec: super::CatalogSpec,
    pub(super) base_pin_digest: String,
    pub(super) status_snapshot: Value,
    pub(super) prepared: PreparedPlan,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct PublisherApproval {
    pub(super) authorization: Authorization,
    pub(super) grants: Vec<PublisherGrant>,
}

impl CatalogGenerationWrite {
    pub(super) fn fast_lane(detail: &PreparedPlan) -> Vec<(String, String)> {
        detail
            .packages
            .iter()
            .filter(|p| p.pin.kind == Kind::Flow && !p.capabilities.is_empty())
            .map(|p| (p.pin.name.clone(), p.pin.version.clone()))
            .collect()
    }

    pub(super) fn id(&self) -> String {
        format!("generation:{}", self.plan_id)
    }

    pub(crate) fn apply(&self, tx: &Transaction<'_>, now: i64) -> Result<(), RegistryError> {
        let pins = serde_json::to_string(&self.pins).unwrap();
        if let Some(plan) = &self.removal_plan {
            tx.execute(
                "INSERT INTO catalog_plan VALUES(?1,?2,'remove',?3,'ready',?4,NULL,?5,?6,?7,?7)",
                params![
                    self.plan_id,
                    self.agent_id,
                    serde_json::to_string(&plan.spec).unwrap(),
                    pins,
                    plan.base_pin_digest,
                    plan.status_snapshot.to_string(),
                    now
                ],
            )?;
            tx.execute(
                "INSERT INTO catalog_prepared VALUES(?1,?2)",
                params![self.plan_id, serde_json::to_string(&plan.prepared).unwrap()],
            )?;
        }
        tx.execute(
            "INSERT INTO catalog_generation(generation_id,agent_id,plan_id,state,closure,pin_digest,created_at_ms,activated_at_ms,error,publisher_facts,installed_by,card_id) VALUES(?1,?2,?3,'approved',?4,?5,?6,NULL,NULL,?7,?8,?9)",
            params![self.id(), self.agent_id, self.plan_id, pins, pin_digest(&self.pins)?, now,
                    serde_json::to_string(&self.facts).unwrap(), self.installed_by, self.card_id],
        )?;
        if let Some(approval) = &self.publisher_approval {
            let principal = serde_json::json!({"requesting_agent_id":self.agent_id,"authorization":approval.authorization});
            for grant in &approval.grants {
                crate::catalog_grants::put_grant(tx, grant, &principal)?;
            }
        }
        if let Some(approval) = &self.review_approval {
            approval.commit_approved_review(tx)?;
        }
        for (name, version) in &self.fast_lane {
            tx.execute("INSERT OR IGNORE INTO catalog_fast_lane(name,version,entered_at_ms) VALUES(?1,?2,?3)", params![name, version, now])?;
        }
        Ok(())
    }

    pub(super) fn commit(self, tx: &Transaction<'_>, now: i64) -> Result<String, RegistryError> {
        self.apply(tx, now)?;
        let id = self.id();
        crate::pending::stage_catalog_generation(self);
        Ok(id)
    }
}
