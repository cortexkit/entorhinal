use super::{InstallEdit, InstallSelection, InstallUpdate, Work};
use crate::{
    encode_result, invalid_params, HandlerError, Principal, ProjectsHandler, RouteAdmission,
    RouteKey,
};
use entorhinal_catalog::{archive, jcs, names, record, semver, sha256_hex};
use entorhinal_core::catalog_agent::CatalogPin;
use entorhinal_core::{catalog_install_target::pack_in_use, catalog_use::UseSummary};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use tokio::time::{timeout_at, Instant};

#[cfg(test)]
mod tests;
mod text_diff;

pub(crate) const PREVIEW: &str = "catalog.update_preview";
pub(super) const MAX_REPLY: usize = 1_048_576;
const MAX_USERS: usize = 256;
const MAX_TEXT: usize = 65_536;
type ReviewedUpdate = (Option<Value>, Option<Comparison>, BTreeMap<String, usize>);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Preview {
    package: String,
    version: String,
}

pub(super) fn installed<'a>(
    selection: &'a InstallSelection,
    name: &str,
) -> Result<&'a CatalogPin, HandlerError> {
    selection
        .closure
        .iter()
        .find(|pin| pin.name == name)
        .ok_or_else(|| HandlerError {
            code: "not_a_root".into(),
            message: "only an installed package can be updated".into(),
            detail: Some(json!({"package":name})),
        })
}

pub(crate) fn admit(admission: &RouteAdmission) -> Result<(), HandlerError> {
    let local_operator = matches!(admission.principal, Some(Principal::Direct))
        && admission.federated_facts().is_none();
    let phone = admission
        .paired_peer()
        .is_some_and(|peer| peer.peer_class == subc_protocol::scope::FederatedPeerClass::Phone)
        && admission.claim_scope().is_none();
    if (local_operator || phone) && admission.flow_id.is_none() {
        Ok(())
    } else {
        Err(HandlerError::new(
            "caller_forbidden",
            "update previews require an operator route",
        ))
    }
}

impl ProjectsHandler {
    pub(crate) async fn serve_update_preview(
        &self,
        params: Value,
        route: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit(PREVIEW, route)?;
        let Preview { package, version } =
            serde_json::from_value(params).map_err(invalid_params)?;
        if package.starts_with(super::GITHUB) {
            super::github::valid_name(&package)?;
            return Err(super::github::diff_unavailable());
        }
        if !names::map_name(&package).is_ok_and(|mapped| mapped.canonical == package)
            || version.parse::<semver::Version>().is_err()
        {
            return Err(HandlerError::new(
                "invalid_params",
                "preview requires a canonical name and exact version",
            ));
        }
        let deadline = received + super::BUDGET;
        let cap = MAX_REPLY;
        #[cfg(test)]
        let cap = self.install_update_reply_limit.unwrap_or(cap);
        let work = self.install_work();
        timeout_at(deadline, async {
            let old = work
                .db(|store| Ok(store.catalog_install_selection()?))
                .await?;
            let update = InstallUpdate {
                name: package,
                version: Some(version),
                commit: None,
                content_sha256: None,
            };
            let change = InstallEdit {
                update: Some(update),
                ..InstallEdit::default()
            };
            let plan = work
                .resolve_edit(&old, &change, (self.clock)(), deadline)
                .await?;
            let (_, comparison, _) = work
                .review_update(
                    &old,
                    &plan.selection,
                    change.update.as_ref().map(|u| u.name.as_str()),
                    None,
                    deadline,
                )
                .await?;
            comparison.expect("update was compared").reply(cap)
        })
        .await
        .map_err(|_| crate::catalog_sql::expired(PREVIEW))?
    }
}

impl Work {
    async fn archive(&self, pin: &CatalogPin) -> Result<Vec<u8>, HandlerError> {
        let d = pin
            .source
            .catalog()
            .ok_or_else(super::github::diff_unavailable)?;
        let digest = d.archive_sha256.clone();
        let cached = self
            .db(move |store| {
                Ok(
                    entorhinal_core::catalog_blob::read_verified(store.store_folder(), &digest)
                        .ok(),
                )
            })
            .await?;
        if let Some(bytes) = cached {
            return Ok(bytes);
        }
        let scope = pin.name.split_once('/').expect("verified pin name").0;
        let verified = self
            .trust(scope.into())
            .await?
            .verify_version(&pin.name, &pin.version)
            .await?;
        if verified.record.archive_sha256 != d.archive_sha256
            || verified.record.manifest_sha256 != d.manifest_sha256
        {
            return Err(HandlerError::new(
                "install_lock_mismatch",
                "package no longer matches the held lock",
            ));
        }
        let digest = d.archive_sha256.clone();
        self.db(move |store| {
            entorhinal_core::catalog_blob::read_verified(store.store_folder(), &digest)
                .map_err(|error| HandlerError::new(error.code, error.message))
        })
        .await
    }

    /// Names of the packages that the roots outside `updated` still hold.
    /// `dependency_updates` are the requested versions of the `updated`
    /// packages that are not roots; a held package whose range rejects one
    /// refuses. Packages in `updated` are not walked: their new releases
    /// replace the held ranges, and the resolver checks those.
    pub(super) async fn held_by_other_roots(
        &self,
        old: &InstallSelection,
        roots: &BTreeMap<String, String>,
        updated: &BTreeSet<&str>,
        dependency_updates: &BTreeMap<&str, semver::Version>,
        deadline: Instant,
    ) -> Result<BTreeSet<String>, HandlerError> {
        let mut kept = BTreeSet::new();
        let mut queue: VecDeque<_> = roots
            .keys()
            .filter(|name| !updated.contains(name.as_str()))
            .cloned()
            .collect();
        while let Some(name) = queue.pop_front() {
            if updated.contains(name.as_str()) || !kept.insert(name.clone()) {
                continue;
            }
            let pin = old.closure.iter().find(|p| p.name == name).ok_or_else(|| {
                HandlerError::new(
                    "install_lock_mismatch",
                    "dependency missing from the held lock",
                )
            })?;
            let bytes = self.archive(pin).await?;
            let requires =
                crate::catalog_sql::until(deadline, "read held package dependencies", move || {
                    let members = read(&bytes)?;
                    let manifest = record::parse_manifest(members["ck.json"])
                        .map_err(crate::catalog_blob::CatalogError::from)?;
                    Ok(manifest.requires.packages)
                })
                .await?;
            // A dependency update must fit the installed dependent, even if a
            // different release of that dependent could take the requested version.
            for (name, version) in dependency_updates {
                if let Some(range) = requires.get(*name) {
                    if !range
                        .parse::<semver::Range>()
                        .is_ok_and(|r| r.satisfies(version))
                    {
                        return Err(super::pin_conflict(
                            name,
                            &version.to_string(),
                            range.clone(),
                            format!("{}@{}", pin.name, pin.version),
                        ));
                    }
                }
            }
            queue.extend(requires.into_keys());
        }
        Ok(kept)
    }

    async fn uses_for(
        &self,
        packages: BTreeSet<&str>,
        deadline: Instant,
    ) -> Result<Vec<Value>, HandlerError> {
        if packages.is_empty() {
            return Ok(vec![]);
        }
        let packages: BTreeSet<_> = packages.into_iter().map(str::to_owned).collect();
        let membership = self.membership(deadline).await;
        self.db(move |store| {
            let shared = store.hub_log_base()?.is_some();
            membership.with(shared, |membership| {
                Ok(store
                    .catalog_uses_for(&packages.iter().map(String::as_str).collect(), membership)?)
            })
        })
        .await
    }

    pub(super) async fn refuse_leaving_uses(
        &self,
        old: &InstallSelection,
        next: &InstallSelection,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let users = self.uses_for(old.leaving(next), deadline).await?;
        if users.is_empty() {
            Ok(())
        } else {
            Err(pack_in_use(users).into())
        }
    }

    pub(super) async fn review_update(
        &self,
        old: &InstallSelection,
        next: &InstallSelection,
        update: Option<&str>,
        add: Option<&str>,
        deadline: Instant,
    ) -> Result<ReviewedUpdate, HandlerError> {
        let Some(subject) = update.or(add) else {
            return Ok((None, None, BTreeMap::new()));
        };
        let changed: BTreeSet<_> = if update.is_some() {
            old.changing(next).into_iter().map(str::to_owned).collect()
        } else {
            old.closure
                .iter()
                .filter(|held| {
                    next.closure.iter().any(|pin| {
                        held.name == pin.name
                            && (held.version != pin.version || !held.same_content(pin))
                    })
                })
                .map(|pin| pin.name.clone())
                .collect()
        };
        if update.is_none() && changed.is_empty() {
            return Ok((None, None, BTreeMap::new()));
        }
        let membership = self.membership(deadline).await;
        let users = self
            .db_until(deadline, "summarize update uses", move |store| {
                let shared = store.hub_log_base()?.is_some();
                membership.with(shared, |membership| {
                    Ok(store.catalog_summarize_uses(
                        &changed.iter().map(String::as_str).collect(),
                        membership,
                        MAX_USERS,
                    )?)
                })
            })
            .await?;
        let Some(update) = update else {
            return Ok((
                Some(json!({
                    "package":subject,
                    "used_by":users.users, "used_by_total":users.total, "used_by_digest":users.digest,
                })),
                None,
                users.by_package,
            ));
        };
        if update.starts_with(super::GITHUB) {
            let before = super::github::lookup(old, update)?;
            let after = super::github::lookup(next, update)?;
            let hashes = |pin: &CatalogPin| {
                pin.source
                    .github()
                    .expect("GitHub update")
                    .content_sha256
                    .clone()
            };
            return Ok((
                Some(json!({
                    "source":"github", "package":update, "from":before.version, "to":after.version,
                    "from_content_sha256":hashes(before), "to_content_sha256":hashes(after),
                    "used_by_digest":users.digest, "used_by_total":users.total,
                    "used_by":users.users,
                })),
                None,
                users.by_package,
            ));
        }
        let before = installed(old, update)?;
        let after = installed(next, update)?;
        let old_archive = self.archive(before).await?;
        let new_archive = self.archive(after).await?;
        let comparison =
            crate::catalog_sql::until(deadline, "compare verified package files", move || {
                Comparison::new(&read(&old_archive)?, &read(&new_archive)?, users)
            })
            .await?;
        let review = comparison.review(update, &before.version, &after.version);
        let uses_by_package = comparison.users_by_package.clone();
        Ok((Some(review), Some(comparison), uses_by_package))
    }
}

pub(super) fn read(bytes: &[u8]) -> Result<BTreeMap<String, &[u8]>, HandlerError> {
    archive::read(bytes).map_err(|error| HandlerError::new("blob_corrupt", error.to_string()))
}

#[derive(Serialize)]
struct FileDiff<'a> {
    path: &'a str,
    change: &'static str,
    old_size: Option<usize>,
    new_size: Option<usize>,
    old_sha256: Option<String>,
    new_sha256: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    text_diff: Option<String>,
}

pub(super) struct Comparison {
    diff: Vec<Value>,
    digest: String,
    counts: BTreeMap<&'static str, usize>,
    users: Vec<Value>,
    total: usize,
    users_digest: String,
    pub(super) users_by_package: BTreeMap<String, usize>,
}

impl Comparison {
    pub(super) fn new(
        old: &BTreeMap<String, &[u8]>,
        new: &BTreeMap<String, &[u8]>,
        uses: UseSummary,
    ) -> Result<Self, HandlerError> {
        let mut counts = BTreeMap::from([("added", 0), ("removed", 0), ("changed", 0)]);
        let mut diff = Vec::new();
        for path in old.keys().chain(new.keys()).collect::<BTreeSet<_>>() {
            let before = old.get(path).copied();
            let after = new.get(path).copied();
            if before == after {
                continue;
            }
            let change = match (before, after) {
                (None, _) => "added",
                (_, None) => "removed",
                _ => "changed",
            };
            *counts.get_mut(change).expect("change count exists") += 1;
            let text_diff = match (before.map(as_text), after.map(as_text)) {
                (Some(None), _) | (_, Some(None)) => None,
                (before, after) => {
                    Some(text_diff::unified(path, before.flatten(), after.flatten()))
                }
            };
            diff.push(
                serde_json::to_value(FileDiff {
                    path,
                    change,
                    old_size: before.map(<[u8]>::len),
                    new_size: after.map(<[u8]>::len),
                    old_sha256: before.map(sha256_hex),
                    new_sha256: after.map(sha256_hex),
                    text_diff,
                })
                .map_err(invalid_params)?,
            );
        }
        let digest =
            sha256_hex(jcs::to_string(&json!(diff)).expect("file comparisons are canonicalizable"));
        Ok(Self {
            diff,
            digest,
            counts,
            users: uses.users,
            total: uses.total,
            users_digest: uses.digest,
            users_by_package: uses.by_package,
        })
    }

    fn review(&self, package: &str, from: &str, to: &str) -> Value {
        json!({"package":package,"from":from,"to":to,"diff_sha256":self.digest,"files":self.counts,"used_by":self.users,"used_by_total":self.total,"used_by_digest":self.users_digest})
    }

    pub(super) fn reply(self, cap: usize) -> Result<Vec<u8>, HandlerError> {
        self.reply_with_truncation(cap, false)
    }

    pub(super) fn reply_for_review(self, cap: usize) -> Result<Vec<u8>, HandlerError> {
        let clipped_uses = self.users.len() < self.total;
        self.reply_with_truncation(cap, clipped_uses)
    }

    fn reply_with_truncation(
        self,
        cap: usize,
        clipped_uses: bool,
    ) -> Result<Vec<u8>, HandlerError> {
        let mut result = json!({"diff":self.diff,"diff_sha256":self.digest,"used_by":self.users,"used_by_total":self.total,"truncated":clipped_uses});
        let full = encode_result(&result)?;
        if full.len() <= cap {
            return Ok(full);
        }
        result["truncated"] = json!(true);
        let mut size = full.len() - usize::from(!clipped_uses);
        if size <= cap {
            return encode_result(result);
        }
        for file in result["diff"]
            .as_array_mut()
            .expect("diff array")
            .iter_mut()
            .rev()
        {
            if let Some(text) = file
                .as_object_mut()
                .expect("file diff object")
                .remove("text_diff")
            {
                size -= ",\"text_diff\":".len() + text.to_string().len();
                if size <= cap {
                    return encode_result(result);
                }
            }
        }
        Err(HandlerError::new(
            "diff_too_large",
            "changed file inventory exceeds the update preview limit",
        ))
    }
}

fn as_text(bytes: &[u8]) -> Option<&str> {
    (bytes.len() <= MAX_TEXT)
        .then(|| std::str::from_utf8(bytes).ok())
        .flatten()
}
