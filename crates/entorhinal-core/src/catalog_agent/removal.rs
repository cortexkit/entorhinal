use super::generation_write::RemovalPlan;
use super::*;
use crate::agent::OperatorApproval;
use crate::mutations::domain;
use entorhinal_catalog::record::parse_manifest;
use std::path::Path;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogRemoveRequest {
    pub agent_id: String,
    pub package: String,
    pub digest: String,
    pub request_key: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct RemovedPackage {
    pub name: String,
    pub version: String,
}

impl RemovedPackage {
    pub fn label(&self) -> String {
        format!("{} {}", self.name, self.version)
    }
}

#[derive(Serialize)]
pub struct CatalogRemovePreview {
    pub drops: Vec<RemovedPackage>,
    pub digest: String,
    #[serde(skip)]
    pub summary: String,
}

struct Removal {
    preview: CatalogRemovePreview,
    plan: RemovalPlan,
}

impl CatalogRemoveRequest {
    fn plan_id(&self) -> String {
        format!(
            "remove:{}",
            sha256_hex(
                serde_json::to_string(&json!([
                    self.agent_id,
                    self.request_key,
                    self.package,
                    self.digest
                ]))
                .unwrap()
            )
        )
    }

    pub fn validate(&self) -> Result<(), RegistryError> {
        validate_subject(&self.agent_id, &self.package)?;
        if !is_hex(&self.digest, 64)
            || self.request_key.is_empty()
            || self.request_key.len() > 128
            || !self.request_key.bytes().all(|b| (0x20..=0x7e).contains(&b))
        {
            return Err(domain(
                "invalid_request",
                "removal requires a preview digest and a printable request key",
            ));
        }
        Ok(())
    }
}

fn operator_remove_stale() -> RegistryError {
    domain(
        "operator_approval_stale",
        "the removal proposal changed; preview it again",
    )
}

fn checked_proposal(
    conn: &Connection,
    folder: &Path,
    req: &CatalogRemoveRequest,
) -> Result<Removal, RegistryError> {
    let proposed = propose(conn, folder, &req.agent_id, &req.package).map_err(|e| match e {
        RegistryError::Domain { .. } => operator_remove_stale(),
        other => other,
    })?;
    if proposed.preview.digest != req.digest {
        return Err(operator_remove_stale());
    }
    Ok(proposed)
}

impl RegistryStore {
    pub fn catalog_remove_preview(
        &self,
        agent: &str,
        package: &str,
    ) -> Result<CatalogRemovePreview, RegistryError> {
        validate_subject(agent, package)?;
        self.read(|conn| Ok(propose(conn, self.store_folder(), agent, package).map(|p| p.preview)))?
    }

    pub fn catalog_remove_precheck(
        &self,
        req: &CatalogRemoveRequest,
    ) -> Result<crate::agent::AgentPrecheck, RegistryError> {
        req.validate()?;
        if let Some(reply) = self.shared_request_cache(PIN_OP, Some(&req.plan_id()))? {
            return Ok(crate::agent::AgentPrecheck::Cached(reply));
        }
        let summary = self.read(|conn| {
            Ok(checked_proposal(conn, self.store_folder(), req).map(|p| p.preview.summary))
        })??;
        Ok(crate::agent::AgentPrecheck::Ready(summary))
    }
}

impl JournalWriter<'_> {
    pub fn catalog_remove(
        &self,
        req: &CatalogRemoveRequest,
        approval: Option<&OperatorApproval>,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        req.validate()?;
        let approval = approval
            .ok_or_else(|| domain("operator_approval_required", "removal was not confirmed"))?;
        let plan_id = req.plan_id();
        self.mutation(PIN_OP, Some(&plan_id), |tx| {
            let proposed = checked_proposal(tx, self.store_folder(), req)?;
            if !approval.approves(&proposed.preview.summary) {
                return Err(operator_remove_stale());
            }
            let plan = proposed.plan;
            let pins = plan
                .prepared
                .packages
                .iter()
                .map(|p| p.pin.clone())
                .collect::<Vec<_>>();
            let generation_id = CatalogGenerationWrite {
                plan_id: plan_id.clone(),
                agent_id: req.agent_id.clone(),
                facts: publisher_facts(&pins, Some(&plan.prepared)),
                pins: pins.clone(),
                installed_by: "person".into(),
                card_id: None,
                fast_lane: vec![],
                removal_plan: Some(plan),
                publisher_approval: None,
                review_approval: None,
            }
            .commit(tx, now)?;
            let mut action = write_pins(
                tx,
                &PinWriteRequest {
                    agent_id: req.agent_id.clone(),
                    pins,
                    request_key: Some(plan_id.clone()),
                },
                now,
                self.principal,
            )?;
            action.value = json!({"generation_id":generation_id});
            Ok(action)
        })
    }
}

fn validate_subject(agent: &str, package: &str) -> Result<(), RegistryError> {
    if agent.is_empty() || !names::map_name(package).is_ok_and(|n| n.canonical == package) {
        return Err(domain(
            "invalid_request",
            "removal requires a Fonso and a canonical package name",
        ));
    }
    Ok(())
}

fn propose(
    conn: &Connection,
    folder: &Path,
    agent: &str,
    package: &str,
) -> Result<Removal, RegistryError> {
    let row = crate::agent::load_row(conn, agent)?
        .filter(|row| row.status == "live")
        .ok_or_else(|| domain("gone", "the Fonso is not live"))?;
    let pins = read_pins(conn, agent)?;
    let mut manifests = crate::catalog_resolution::retain_after_removal(&pins, package, |pin| {
        // The pin authenticates the exact manifest independently of registry
        // availability and of any status changes since the pin was installed.
        let manifest = crate::catalog_blob::read_verified(
            folder,
            &pin.source
                .catalog()
                .expect("legacy agent catalog pin")
                .manifest_sha256,
        )
        .ok()
        .and_then(|bytes| parse_manifest(&bytes).ok())
        .filter(|m| m.name == pin.name && m.version == pin.version && m.kind == pin.kind);
        manifest.ok_or_else(|| RegistryError::Domain {
            code: "pinned_manifest_missing".into(),
            message: "cannot verify a retained pin's local manifest".into(),
            detail: Some(json!({"package":pin.name,"version":pin.version})),
        })
    })?;
    let base_pin_digest = pin_digest(&pins)?;
    // Keep the installed first-party evidence for retained exact pins. Never
    // infer a new certification or consult publisher grants while removing.
    let prior: Option<String> = conn.query_row(
        "SELECT p.detail FROM catalog_generation g JOIN catalog_prepared p USING(plan_id)
         WHERE g.agent_id=?1 AND g.pin_digest=?2 ORDER BY g.created_at_ms DESC,g.generation_id DESC LIMIT 1",
        params![agent, base_pin_digest], |r| r.get(0),
    ).optional()?;
    let prior = prior.map(decode::<PreparedPlan>).transpose()?;
    let mut drops = Vec::new();
    let mut packages = Vec::new();
    for pin in pins {
        if let Some(manifest) = manifests.remove(&pin.name) {
            let package = prior
                .as_ref()
                .and_then(|p| p.packages.iter().find(|p| p.pin == pin));
            let scripts = &manifest.body["scripts"];
            packages.push(package.cloned().unwrap_or_else(|| PreparedPackage {
                pin,
                trust: "first_contact".into(),
                capabilities: manifest.requires.capabilities,
                has_scripts: scripts.as_array().is_some_and(|s| !s.is_empty())
                    || scripts.as_object().is_some_and(|s| !s.is_empty())
                    || (manifest.kind == Kind::Flow && !manifest.body["script"].is_null()),
                root_certified: false,
            }));
        } else {
            drops.push(RemovedPackage {
                name: pin.name,
                version: pin.version,
            });
        }
    }
    let subject = drops
        .iter()
        .position(|pin| pin.name == package)
        .expect("requested pin is dropped");
    drops[..=subject].rotate_right(1);
    let closure = packages.iter().map(|p| p.pin.clone()).collect::<Vec<_>>();
    let status_snapshot = status_snapshot(conn, &closure)?;
    let summary = removal_summary(&row.name, &drops);
    let digest = sha256_hex(
        &jcs::to_string(&json!([
            "remove",
            agent,
            package,
            base_pin_digest,
            summary,
            drops,
            packages,
            status_snapshot
        ]))
        .map_err(|e| domain("storage_error", e.to_string()))?,
    );
    Ok(Removal {
        preview: CatalogRemovePreview {
            drops,
            digest,
            summary,
        },
        plan: RemovalPlan {
            spec: CatalogSpec {
                package: package.into(),
                range: "*".into(),
            },
            base_pin_digest,
            status_snapshot,
            prepared: PreparedPlan {
                packages,
                checks: vec![],
                moves: Value::Null,
                connect_ref: None,
                persona_review: None,
            },
        },
    })
}

pub fn removal_summary(agent: &str, drops: &[RemovedPackage]) -> String {
    use crate::prompt_text::escape_untrusted as escape;
    let Some((subject, dependencies)) = drops.split_first() else {
        return String::new();
    };
    let mut summary = format!("Remove {} from {}", escape(&subject.label()), escape(agent));
    if !dependencies.is_empty() {
        let labels = dependencies
            .iter()
            .map(|package| escape(&package.label()))
            .collect::<Vec<_>>();
        summary.push_str(&format!(
            ". Also removes unused dependencies: {}",
            labels.join(", ")
        ));
    }
    summary
}

#[test]
fn prompt_text_package_removal_escapes_agent_and_package() {
    crate::prompt_text::fixtures::assert_prompt("Remove Sample Name 1 from Sample Name", |name| {
        removal_summary(
            name,
            &[RemovedPackage {
                name: name.into(),
                version: "1".into(),
            }],
        )
    });
}
