use super::{reached_packages, Binding, Built, ReviewChange, Rows, Work};
use crate::{catalog_consumer::InstalledCatalog, HandlerError};
use entorhinal_catalog::Kind;
use entorhinal_core::{catalog_agent::CatalogPin, catalog_review_v2::StoredReview, RegistryError};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;
use tokio::time::Instant;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ApproveHere {
    pub(super) name: String,
    pub(super) version: String,
}

impl ApproveHere {
    fn not_needed(&self) -> HandlerError {
        HandlerError {
            code: "approval_not_needed".into(),
            message: "the selected release and its dependencies do not need approval here".into(),
            detail: Some(json!({"name":self.name,"version":self.version})),
        }
    }

    fn selection_changed(&self) -> HandlerError {
        HandlerError {
            code: "review_changed".into(),
            message: "the local install approval no longer matches the selection or approval state"
                .into(),
            detail: Some(json!({"name":self.name,"version":self.version})),
        }
    }
}

pub(super) struct LocalApproval {
    pub(super) pin_digest: String,
    pub(super) incarnation_digest: String,
    pub(super) packages: Vec<CatalogPin>,
}

impl Work {
    pub(super) async fn build_approval_review(
        &self,
        change: &ReviewChange,
        binding: &Binding,
        connect_ref: &str,
        deadline: Instant,
        rechecking: Option<&StoredReview>,
    ) -> Result<Built<LocalApproval>, HandlerError> {
        let ReviewChange::ApproveHere(approval) = change else {
            unreachable!("building a local approval review")
        };
        let selection = self
            .db(|store| Ok(store.catalog_install_selection()?))
            .await?;
        let pin_digest = selection.digest().map_err(RegistryError::from)?;
        let incarnation_digest = selection.incarnation_digest();
        // A shared selection change invalidates the approval even if this
        // computer cannot fetch and verify the newly selected releases.
        if rechecking.is_some_and(|review| {
            review.internal["pin_digest"] != pin_digest
                || review.internal["incarnation_digest"] != incarnation_digest
        }) {
            return Err(approval.selection_changed());
        }
        let subject_pin = selection
            .closure
            .iter()
            .find(|pin| pin.name == approval.name && pin.version == approval.version)
            .ok_or_else(|| approval.not_needed())?;
        let (candidates, requires) = self.verify_locked_selection(&selection).await?;
        let reached = reached_packages(&approval.name, &requires);
        let prepared: Vec<_> = super::super::prepared_packages(&selection, &candidates)
            .into_iter()
            .filter(|pkg| reached.contains(&pkg.pin.name))
            .collect();
        let unapproved = self
            .db({
                let prepared = prepared.clone();
                move |store| {
                    let mut needed = Vec::new();
                    for pkg in prepared {
                        if store
                            .catalog_install_local_approval_needed(&pkg.pin, pkg.root_certified)?
                        {
                            needed.push(pkg.pin);
                        }
                    }
                    Ok(needed)
                }
            })
            .await?;
        if unapproved.is_empty() {
            return Err(approval.not_needed());
        }
        let machine = self.machine_id.as_deref().ok_or_else(|| {
            HandlerError::new(
                "machine_identity_unavailable",
                "cannot bind the approval to this computer",
            )
        })?;

        let catalog = match InstalledCatalog::read(self.daemon.as_ref()).await {
            Ok(catalog) => Some(catalog),
            Err(error) if error.code == "consumer_unavailable" => None,
            Err(error) => return Err(error),
        };
        let skipped = match &catalog {
            Some(catalog) => {
                let recorded = self.recorded_skips(&selection, &selection).await?;
                super::super::skipped_packages(&selection, &requires, catalog, &recorded)
            }
            None => BTreeMap::new(),
        };
        // This computer's install generation leaves a skipped package out, so
        // the package needs no approval here and must not get one unchecked.
        // When every unapproved package is skipped, there is nothing this
        // review can approve, and it stays incomplete.
        let applicable: Vec<_> = unapproved
            .iter()
            .filter(|pin| !skipped.contains_key(&pin.name))
            .cloned()
            .collect();
        let leaves_out_skipped = !applicable.is_empty();
        let packages_to_approve = if leaves_out_skipped {
            applicable
        } else {
            unapproved
        };

        let rows = Rows {
            candidates: &candidates,
            requires: &requires,
        };
        let manifest = rows.manifest(subject_pin);
        let mut subject = json!({"name":subject_pin.name,"version":subject_pin.version,
            "kind":subject_pin.kind,"summary":manifest.map_or("", |m| m.summary.as_str())});
        if let Some(title) = manifest.and_then(|m| m.title.as_ref()) {
            subject["title"] = json!(title);
        }
        let packages: Vec<_> = prepared
            .iter()
            .map(|pkg| {
                let pin = &pkg.pin;
                let summary = rows.manifest(pin).map_or("", |m| m.summary.as_str());
                let mut row = rows.row(pin, "present", None, summary);
                if packages_to_approve.contains(pin) {
                    row["approval_here"] = json!("needed");
                } else if leaves_out_skipped && skipped.contains_key(&pin.name) {
                    row["here"] = json!("skipped");
                }
                row
            })
            .collect();

        let mut complete = catalog.is_some();
        let mut incomplete = super::Incomplete::default();
        let mut checked = Vec::new();
        if let Some(catalog) = &catalog {
            let flow_consumer = catalog.kinds().contains(&Kind::Flow);
            for pkg in prepared {
                if let Some(skip) = skipped.get(&pkg.pin.name) {
                    if leaves_out_skipped {
                        continue;
                    }
                    complete = false;
                    for reason in super::Unchecked::skipped(&skip.reason, pkg.pin.kind, catalog) {
                        incomplete.add(&pkg.pin, &reason);
                    }
                } else if flow_consumer && pkg.pin.kind == Kind::Flow {
                    checked.push(pkg);
                }
            }
        } else {
            incomplete.add_all(
                prepared.iter().map(|pkg| &pkg.pin),
                &super::Unchecked::catalog_unreadable(),
            );
        }
        let requests: Vec<_> = checked
            .iter()
            .map(|package| super::ReviewPackage {
                package,
                present: true,
                before: None,
            })
            .collect();
        let sections = self
            .review_sections(
                &checked,
                &requests,
                &requires,
                &pin_digest,
                None,
                deadline,
                false,
                // Only the flow consumer is asked, and its picks are left out.
                Default::default(),
            )
            .await?;
        if let Err(reason) = &sections {
            incomplete.add_all(checked.iter().map(|pkg| &pkg.pin), reason);
        }
        let sections = sections.ok();
        complete &= sections.is_some();
        let (sections, sources, _, _, _) =
            super::assemble(sections.unwrap_or_default(), &candidates, connect_ref)?;
        let mut body = json!({
            "complete":complete,"change":change,"subject":subject,"packages":packages,
            "sections":sections,"sources":sources.iter().map(|s| json!({"source_ref":s["source_ref"],
                "package":s["package"],"version":s["version"],"language":s["language"],
                "bytes":s["bytes"],"sha256":s["sha256"]})).collect::<Vec<_>>(),
        });
        // A complete review has no `incomplete` member at all.
        if !complete {
            body["incomplete"] = incomplete.to_json();
        }
        let authority = json!({"machine_id":machine,"pin_digest":pin_digest,
            "incarnations":incarnation_digest,"approve_here":packages_to_approve});
        let digest = super::digest(&body, binding, &authority)?;
        Ok(Built {
            body,
            internal: json!({"connect_ref":connect_ref,"sources":sources,"pin_digest":pin_digest,
                "incarnation_digest":incarnation_digest}),
            digest,
            proposal: LocalApproval {
                pin_digest,
                incarnation_digest,
                packages: packages_to_approve,
            },
            authority,
        })
    }
}
