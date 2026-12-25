use super::{
    catalog_sections, decode, install_card, invalid, CatalogHirePlacement, CatalogHireSpec,
    CatalogInstallCard, PreparedPlan, RegistryStore,
};
use crate::agent::consent::{
    self, ConsentRequest, ConsentTransaction, ConsentWrite, GrantContainer, RecordedPicks,
    RecordedSettlement, RequestIdentity, RequestState,
};
use crate::mutations::domain;
use crate::RegistryError;
use entorhinal_catalog::{jcs, names, sha256_hex};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

const REVIEW_TOOL: &str = "catalog_review";
pub(crate) const V43_CATALOG_REVIEW: &str = "CREATE UNIQUE INDEX catalog_review_id \
    ON consent_request(request_key) WHERE tool='catalog_review';";

pub fn review_expired() -> RegistryError {
    domain(
        "review_expired",
        "start another install with a new request key",
    )
}

pub fn mint_connect_ref() -> Result<String, RegistryError> {
    let mut bytes = [0; 16];
    getrandom::getrandom(&mut bytes)
        .map_err(|_| domain("entropy_unavailable", "cannot allocate connect ref"))?;
    Ok(format!("{:032x}", u128::from_be_bytes(bytes)))
}

#[derive(Clone)]
pub struct CatalogReview {
    pub id: String,
    pub digest: String,
    pub expires_at_ms: i64,
    pub presence: bool,
    pub connect_ref: Option<String>,
    content: Value,
}

impl CatalogReview {
    fn new(
        agent: &str,
        id: String,
        spec: &ReviewSpec,
        prepared: &PreparedPlan,
        saved_digest: Option<String>,
    ) -> Result<Self, RegistryError> {
        let package = prepared
            .packages
            .iter()
            .find(|package| package.pin.name == spec.package)
            .ok_or_else(|| invalid("catalog consent target is missing its requested package"))?;
        let persona = prepared.persona_review.as_ref();
        let mut sections = catalog_sections(&prepared.checks, Some(&package.pin), persona)?;
        sections
            .as_array_mut()
            .expect("catalog facts are an array")
            .extend(super::github_card_facts(
                &prepared.packages,
                spec.update.as_ref(),
            ));
        let picks = prepared.picks();
        let presence = picks.is_some()
            || spec.hire.is_some()
                && prepared
                    .packages
                    .iter()
                    .any(|package| !package.root_certified);
        let mut content = json!({
            "subject": {"name":package.pin.name, "version":package.pin.version},
            "sections": sections,
            "presence": presence,
        });
        if let Some(persona) = persona {
            content["subject"]["summary"] = json!(persona.summary);
            content["packages"] = json!(persona.packages);
        }
        if let Some(title) = &spec.title {
            content["subject"]["title"] = json!(title);
        }
        if let Some(d) = package.pin.source.catalog() {
            let scope = names::map_name(&package.pin.name)
                .map_err(|_| invalid("invalid package name in a prepared review"))?
                .scope;
            content["publisher"] =
                json!({"scope":format!("@{scope}"), "fingerprint":d.publisher_fingerprint});
            if package.root_certified {
                content["publisher"]["first_party"] = json!(true);
            }
        }
        if let Some((_, picks)) = picks {
            content["picks"] = picks.card_picks.clone();
        }
        if let Some(update) = &spec.update {
            content["update"] = update.clone();
        }
        let mut needs: Vec<_> = prepared
            .checks
            .iter()
            .flat_map(|check| {
                check.needs.iter().map(|need| {
                    (
                        need.provider.as_str(),
                        check.module_id.as_str(),
                        need.resource.as_deref(),
                    )
                })
            })
            .collect();
        needs.sort_unstable();
        needs.dedup();
        let digest = match saved_digest {
            Some(digest) => digest,
            None => {
                // Bind both the visible fields and the inputs consumers will
                // later read as approval proof.
                let mut prepared = json!(prepared);
                let prepared_fields = prepared
                    .as_object_mut()
                    .expect("prepared plan is an object");
                prepared_fields.remove("connect_ref");
                // Persona display data is bound in the visible review.
                prepared_fields.remove("persona_review");
                for check in prepared["checks"]
                    .as_array_mut()
                    .expect("checks are an array")
                {
                    let check = check.as_object_mut().expect("check is an object");
                    check.remove("needs");
                    // The visible flow is already bound in the review sections.
                    check.remove("review_flow");
                }
                let mut proof = json!({"agent_id":agent,"review":content,"prepared":prepared});
                // Provider-only needs may disappear once connected, so they
                // do not affect approval. Bind the exact server URLs instead.
                let resource_needs: Vec<_> = needs
                    .iter()
                    .filter_map(|&(provider, consumer, resource)| {
                        Some(json!({"provider":provider,"consumer":consumer,"resource":resource?}))
                    })
                    .collect();
                if !resource_needs.is_empty() {
                    proof["needs"] = json!(resource_needs);
                }
                if let Some(hire) = &spec.hire {
                    let (field, id) = match &hire.placement {
                        CatalogHirePlacement::Project(id) => ("project_id", id),
                        CatalogHirePlacement::Workspace(id) => ("workspace_id", id),
                    };
                    proof[field] = json!(id);
                }
                let canonical = jcs::to_string(&proof)
                    .map_err(|_| invalid("review cannot be canonicalized"))?;
                sha256_hex(canonical.as_bytes())
            }
        };
        // The prepared pin already binds the kind. Derive the display field
        // without changing the digest used to resume a checked install.
        content["subject"]["kind"] = json!(package.pin.kind);
        if let Some(connect_ref) = &prepared.connect_ref {
            if !needs.is_empty() {
                content["needs"] = Value::Array(
                    needs
                        .into_iter()
                        .map(|(provider, consumer, resource)| {
                            let mut row = json!({"provider":provider,"consumer":consumer,"connect_ref":connect_ref});
                            if let Some(resource) = resource {
                                row["resource"] = json!(resource);
                            }
                            row
                        })
                        .collect(),
                );
            }
        }
        Ok(Self {
            id,
            digest,
            expires_at_ms: spec.expires_at_ms,
            presence,
            connect_ref: prepared.connect_ref.clone(),
            content,
        })
    }

    pub fn reply(&self) -> Value {
        let mut reply = self.content.clone();
        reply["state"] = json!("review");
        reply["review_id"] = json!(self.id);
        reply["review_digest"] = json!(self.digest);
        reply
    }

    pub fn connection_consumers(&self) -> impl Iterator<Item = &str> {
        self.content["needs"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|row| row["consumer"].as_str())
    }

    pub fn check_expiry(&self, now: i64) -> Result<(), RegistryError> {
        if now >= self.expires_at_ms {
            return Err(review_expired());
        }
        Ok(())
    }
}

#[derive(Deserialize, Serialize)]
pub(super) struct ReviewSpec {
    package: String,
    expires_at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) hire: Option<CatalogHireSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    update: Option<Value>,
}

impl ReviewSpec {
    pub(super) fn check_expiry(&self, now: i64) -> Result<(), RegistryError> {
        if now >= self.expires_at_ms {
            return Err(review_expired());
        }
        Ok(())
    }
}

fn saved_plan(write: String) -> rusqlite::Result<(ReviewSpec, PreparedPlan)> {
    let write: ConsentWrite = decode(write)?;
    let spec =
        serde_json::from_value(write.arguments).map_err(crate::shared_entry::decode_error)?;
    let prepared =
        serde_json::from_value(write.target).map_err(crate::shared_entry::decode_error)?;
    Ok((spec, prepared))
}

fn review_identity(agent: &str, id: &str) -> RequestIdentity {
    RequestIdentity {
        agent_id: agent.into(),
        tool: REVIEW_TOOL.into(),
        request_key: id.into(),
    }
}

pub(super) struct SavedReview {
    pub(super) agent: String,
    digest: String,
    plan: String,
    settlement: Option<String>,
}

impl SavedReview {
    pub(super) fn spec(&self) -> rusqlite::Result<ReviewSpec> {
        Ok(saved_plan(self.plan.clone())?.0)
    }
}

pub(super) fn read(conn: &Connection, id: &str) -> rusqlite::Result<Option<SavedReview>> {
    conn.query_row(
        "SELECT r.agent_id, r.args_digest, w.plan_json, CASE WHEN r.state='applied' THEN r.settlement_json END
         FROM consent_request r
         JOIN consent_write_plan w USING(agent_id, tool, request_key)
         WHERE r.tool='catalog_review' AND r.request_key=?1",
        [id],
        |r| Ok(SavedReview { agent: r.get(0)?, digest: r.get(1)?, plan: r.get(2)?, settlement: r.get(3)? }),
    )
    .optional()
}

pub(crate) fn read_card(
    conn: &Connection,
    id: &str,
) -> rusqlite::Result<Option<CatalogInstallCard>> {
    let Some(saved) = read(conn, id)? else {
        return Ok(None);
    };
    let (spec, prepared) = saved_plan(saved.plan)?;
    let mut card = install_card(
        spec.package,
        prepared,
        saved.settlement.map(decode).transpose()?,
        Some(spec.expires_at_ms),
    )?;
    card.hire = spec.hire.is_some();
    Ok(Some(card))
}

impl RegistryStore {
    pub fn catalog_review(&self, id: &str) -> Result<Option<CatalogReview>, RegistryError> {
        let Some(saved) = self.read(|conn| read(conn, id))? else {
            return Ok(None);
        };
        let (spec, prepared) = saved_plan(saved.plan)?;
        Ok(Some(CatalogReview::new(
            &saved.agent,
            id.into(),
            &spec,
            &prepared,
            Some(saved.digest),
        )?))
    }

    /// Save a new immutable proof and advance the request's active review in
    /// the same transaction. An older id keeps its own snapshot and can never
    /// be approved through this request again.
    pub fn catalog_prepare_review(
        &self,
        request: &ConsentRequest,
        current: Option<&CatalogReview>,
        package: &str,
        prepared: &PreparedPlan,
        now: i64,
        lifetime_ms: i64,
    ) -> Result<CatalogReview, RegistryError> {
        self.save_catalog_review(
            request,
            current,
            package,
            prepared,
            now,
            lifetime_ms,
            None,
            None,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn catalog_prepare_target_review(
        &self,
        request: &ConsentRequest,
        current: Option<&CatalogReview>,
        package: &str,
        prepared: &PreparedPlan,
        update: Option<Value>,
        title: Option<String>,
        now: i64,
        lifetime_ms: i64,
    ) -> Result<CatalogReview, RegistryError> {
        self.save_catalog_review(
            request,
            current,
            package,
            prepared,
            now,
            lifetime_ms,
            None,
            update,
            title,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn save_catalog_review(
        &self,
        request: &ConsentRequest,
        current: Option<&CatalogReview>,
        package: &str,
        prepared: &PreparedPlan,
        now: i64,
        lifetime_ms: i64,
        hire: Option<CatalogHireSpec>,
        update: Option<Value>,
        title: Option<String>,
    ) -> Result<CatalogReview, RegistryError> {
        let spec = ReviewSpec {
            package: package.into(),
            expires_at_ms: current.map_or(now.saturating_add(lifetime_ms), |review| {
                review.expires_at_ms
            }),
            hire,
            update,
            title,
        };
        let mut review = CatalogReview::new(
            &request.identity.agent_id,
            String::new(),
            &spec,
            prepared,
            None,
        )?;
        review.check_expiry(now)?;
        if let Some(current) = current.filter(|current| current.digest == review.digest) {
            return Ok(current.clone());
        }
        let mut bytes = [0; 16];
        getrandom::getrandom(&mut bytes)
            .map_err(|_| domain("entropy_unavailable", "cannot allocate review id"))?;
        review.id = format!("review-{:032x}", u128::from_be_bytes(bytes));
        let identity = review_identity(&request.identity.agent_id, &review.id);
        self.consent_transaction(|tx| {
            if spec.hire.is_some() {
                super::hire::require_unused_id(tx.tx, &request.identity.agent_id)?;
                tx.begin_request(request)?;
            }
            // begin_request would otherwise replay an old proof if its id and
            // digest collided for this agent.
            if tx.request(&identity)?.is_some() {
                return Err(crate::agent::AgentMutationError::new("entropy_unavailable", "review id was already allocated"));
            }
            let key = &request.identity;
            let expected = current.map(|review| review.id.as_str());
            let changed = tx.tx.execute(
                "UPDATE consent_request SET elicitation_id=?6 WHERE agent_id=?1 AND tool=?2 AND request_key=?3
                 AND args_digest=?4 AND elicitation_id IS ?5 AND state='awaiting'",
                params![key.agent_id, key.tool, key.request_key, request.args_digest, expected, review.id],
            )?;
            if changed != 1 {
                return Err(crate::agent::AgentMutationError::new("consent_lost", "active install review changed"));
            }
            tx.begin_request(&ConsentRequest {
                identity: identity.clone(),
                args_digest: review.digest.clone(),
                scope_ref: String::new(),
                scope_epoch: 0,
                created_at_ms: now,
                elicitation_id: Some(review.id.clone()),
                settlement: None,
                state: RequestState::Awaiting,
                outcome: None,
            })?;
            tx.save_write_plan(&identity, &ConsentWrite {
                tool: REVIEW_TOOL.into(),
                arguments: json!(spec),
                target: json!(prepared),
                grant_class: None,
                scope_id: None,
                folder_checkout: None,
                card_policy: Default::default(),
            })
        })?;
        Ok(review)
    }

    /// The signed containers of an approved review that Approvals didn't accept
    /// yet. Empty once they were published, and for a review without any.
    pub fn catalog_approval_unpublished_grants(
        &self,
        review_id: &str,
    ) -> Result<Vec<GrantContainer>, RegistryError> {
        let settlement: Option<String> = self.read(|conn| {
            conn.query_row(
                "SELECT settlement_json FROM consent_request
                 WHERE tool=?1 AND request_key=?2 AND state='applied'
                   AND json_extract(outcome_json,'$.grant_publish_pending')",
                params![REVIEW_TOOL, review_id],
                |row| row.get(0),
            )
            .optional()
        })?;
        Ok(settlement
            .map(decode::<RecordedSettlement>)
            .transpose()?
            .map(|settlement| settlement.grant_containers)
            .unwrap_or_default())
    }

    /// Records that Approvals accepted the permissions of an approved review,
    /// with the containers that count. Approvals keeps the first container it
    /// saw for a permission, so another device's signature can take the place
    /// of the one saved here. The new list must name the same permissions in
    /// the same order.
    pub fn update_catalog_approval_grant_containers(
        &self,
        review_id: &str,
        grant_containers: &[GrantContainer],
    ) -> Result<(), RegistryError> {
        self.review_transaction(|tx| {
            let saved = read(tx, review_id)?.ok_or_else(review_expired)?;
            let mut settlement: RecordedSettlement = saved
                .settlement
                .map(decode)
                .transpose()?
                .ok_or_else(|| domain("consent_lost", "the install review was not approved"))?;
            let permissions = |containers: &[GrantContainer]| -> Vec<_> {
                containers
                    .iter()
                    .map(|container| (container.section.clone(), container.grant_id.clone()))
                    .collect()
            };
            if permissions(&settlement.grant_containers) != permissions(grant_containers) {
                return Err(domain(
                    "grant_containers_mismatch",
                    "the containers are not for the permissions of this approval",
                ));
            }
            settlement.grant_containers = grant_containers.to_vec();
            let identity = review_identity(&saved.agent, review_id);
            tx.execute(
                "UPDATE consent_request SET settlement_json=?4,
                     outcome_json=json_remove(outcome_json,'$.grant_publish_pending')
                 WHERE agent_id=?1 AND tool=?2 AND request_key=?3",
                params![
                    identity.agent_id,
                    identity.tool,
                    identity.request_key,
                    json!(settlement).to_string()
                ],
            )?;
            Ok(())
        })
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct CatalogReviewApproval {
    pub id: String,
    pub digest: String,
    pub selections: Option<Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub grant_containers: Vec<GrantContainer>,
}

impl CatalogReviewApproval {
    pub fn check_selections(&self, prepared: &PreparedPlan) -> Result<(), RegistryError> {
        if let Some((_, picks)) = prepared.picks() {
            picks.verify_selections(self.selections.as_ref())?;
        } else if self.selections.is_some() {
            return Err(domain("pick_invalid", "the review did not offer any picks"));
        }
        Ok(())
    }
}

pub(super) fn prepare_approved_review(
    tx: &Transaction<'_>,
    request: &RequestIdentity,
    active_id: &str,
    package: &str,
    prepared: &PreparedPlan,
    approval: CatalogReviewApproval,
    now: i64,
) -> Result<ReviewApprovalWrite, RegistryError> {
    let stale = || domain("plan_stale", "the active install review changed");
    if approval.id != active_id {
        return Err(stale());
    }
    let identity = review_identity(&request.agent_id, active_id);
    let row = consent::load_request(tx, &identity)?.ok_or_else(stale)?;
    let saved = read(tx, active_id)?.ok_or_else(stale)?;
    let (spec, _) = saved_plan(saved.plan)?;
    let current = CatalogReview::new(
        &request.agent_id,
        approval.id.clone(),
        &spec,
        prepared,
        None,
    )?;
    let expiry_checked_at = if spec.hire.is_some() {
        let staged = consent::load_request(tx, request)?.ok_or_else(stale)?;
        if request.tool != super::hire::HIRE_INSTALL {
            return Err(stale());
        }
        staged.created_at_ms
    } else {
        now
    };
    current.check_expiry(expiry_checked_at)?;
    if spec.package != package
        || current.digest != approval.digest
        || row.args_digest != approval.digest
        || row.state != RequestState::Awaiting
        || row.settlement.is_some()
    {
        return Err(stale());
    }
    approval.check_selections(prepared)?;
    Ok(ReviewApprovalWrite {
        request: request.clone(),
        identity,
        digest: approval.digest,
        settlement: RecordedSettlement {
            state: "answered".into(),
            choice: Some("approve_once".into()),
            elicitation_id: approval.id,
            settled_at_ms: now,
            picks: prepared.picks().map(|(_, picks)| {
                Box::new(RecordedPicks {
                    picks_digest: Some(picks.picks_digest.clone()),
                    presence: spec.hire.is_none().then(|| "verified".into()),
                    selections: approval.selections,
                })
            }),
            grant_containers: approval.grant_containers,
        },
    })
}

pub(crate) fn approve_saved_review(
    tx: &Transaction<'_>,
    request: &ConsentRequest,
    approval: CatalogReviewApproval,
    now: i64,
) -> Result<(), RegistryError> {
    let active_id = request
        .elicitation_id
        .as_deref()
        .ok_or_else(review_expired)?;
    let saved = read(tx, active_id)?.ok_or_else(review_expired)?;
    let (spec, prepared) = saved_plan(saved.plan)?;
    prepare_approved_review(
        tx,
        &request.identity,
        active_id,
        &spec.package,
        &prepared,
        approval,
        now,
    )?
    .commit_approved_review(tx)
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct ReviewApprovalWrite {
    request: RequestIdentity,
    identity: RequestIdentity,
    digest: String,
    settlement: RecordedSettlement,
}

impl ReviewApprovalWrite {
    pub(super) fn commit_approved_review(&self, tx: &Transaction<'_>) -> Result<(), RegistryError> {
        let consent = ConsentTransaction { tx };
        let current = consent.request(&self.request)?;
        if !current.is_some_and(|row| {
            row.state == RequestState::Awaiting
                && row.elicitation_id.as_deref() == Some(self.settlement.elicitation_id.as_str())
        }) {
            return Err(domain("consent_lost", "active install review changed"));
        }
        if !consent.record_settlement(&self.identity, &self.digest, "", 0, &self.settlement)? {
            return Err(domain("consent_lost", "review can no longer be approved"));
        }
        let mut outcome = json!({"state":"approved"});
        if !self.settlement.grant_containers.is_empty() {
            // Signed permissions are published only after the install has
            // committed, so they start out as not published.
            outcome["grant_publish_pending"] = json!(true);
        }
        consent.finish_request(
            &self.identity,
            &self.digest,
            RequestState::Applied,
            &outcome,
        )?;
        Ok(())
    }
}
