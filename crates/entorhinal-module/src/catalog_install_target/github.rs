use super::{Candidates, InstallEdit, InstallSelection};
use crate::HandlerError;
use entorhinal_catalog::github_skills::GithubSkillRef;
use entorhinal_core::{catalog_agent::CatalogPin, catalog_pin_source::PREFIX, catalog_resolution};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

fn invalid(field: &str) -> HandlerError {
    HandlerError {
        code: "source_invalid".into(),
        message: format!("invalid GitHub skill {field}"),
        detail: Some(json!({"field":field})),
    }
}

pub(super) fn reference(
    name: &str,
    version: Option<&str>,
    commit: Option<&str>,
    hash: Option<&str>,
) -> Result<Option<GithubSkillRef>, HandlerError> {
    if !name.starts_with(PREFIX) {
        if commit.is_some() {
            return Err(invalid("commit"));
        }
        if hash.is_some() {
            return Err(invalid("content_sha256"));
        }
        return Ok(None);
    }
    if version.is_some() {
        return Err(invalid("version"));
    }
    parse_ref(&json!({"skill":name,"commit":commit,"content_sha256":hash})).map(Some)
}

fn parse_ref(reference: &Value) -> Result<GithubSkillRef, HandlerError> {
    GithubSkillRef::parse(reference).map_err(|error| {
        let field = error.field.as_deref().and_then(|s| s.rsplit('.').next());
        invalid(match field {
            Some("commit") => "commit",
            Some("content_sha256") => "content_sha256",
            _ => "name",
        })
    })
}

pub(super) fn validate_edit_members(item: &Value) -> Result<(), HandlerError> {
    if let Some(name) = item["name"].as_str() {
        if name.starts_with(PREFIX) {
            if item.get("version").is_some() {
                return Err(invalid("version"));
            }
            if let Some(kind) = item.get("kind").filter(|kind| **kind != "skill") {
                return Err(HandlerError {
                    code: "kind_not_allowed".into(),
                    message: "a GitHub entry must be a skill".into(),
                    detail: Some(json!({"field":"kind","name":name,"kind":kind})),
                });
            }
            parse_ref(
                &json!({"skill":name,"commit":item["commit"],"content_sha256":item["content_sha256"]}),
            )?;
        } else {
            for field in ["commit", "content_sha256"] {
                if item.get(field).is_some() {
                    return Err(invalid(field));
                }
            }
        }
    }
    Ok(())
}

pub(super) fn valid_name(name: &str) -> Result<bool, HandlerError> {
    reference(name, None, Some(&"0".repeat(40)), Some(&"0".repeat(64))).map(|_| true)
}

pub(super) fn diff_unavailable() -> HandlerError {
    HandlerError::new(
        "diff_unavailable",
        "Entorhinal does not hold GitHub skill files",
    )
}

pub(super) fn lookup<'a>(
    selection: &'a InstallSelection,
    name: &str,
) -> Result<&'a CatalogPin, HandlerError> {
    selection
        .closure
        .iter()
        .find(|pin| pin.name == name && pin.source.github().is_some())
        .ok_or_else(|| HandlerError {
            code: "not_installed".into(),
            message: "GitHub skill is not installed".into(),
            detail: Some(json!({"name":name})),
        })
}

pub(super) struct GithubPins {
    held: BTreeMap<String, CatalogPin>,
    roots: BTreeSet<String>,
}

impl GithubPins {
    pub(super) fn from_selection(selection: &InstallSelection) -> Self {
        let held: BTreeMap<_, _> = selection
            .closure
            .iter()
            .filter(|p| p.source.github().is_some())
            .map(|p| (p.name.clone(), p.clone()))
            .collect();
        let roots = held
            .values()
            .filter(|pin| pin.root)
            .map(|p| p.name.clone())
            .collect();
        Self { held, roots }
    }

    pub(super) fn apply(
        &mut self,
        edit: &InstallEdit,
        old: &InstallSelection,
    ) -> Result<(), HandlerError> {
        for name in &edit.remove {
            self.roots.remove(name);
        }
        if let Some(update) = edit.update.as_ref().filter(|u| u.name.starts_with(PREFIX)) {
            let before = lookup(old, &update.name)?;
            let reference = reference(
                &update.name,
                update.version.as_deref(),
                update.commit.as_deref(),
                update.content_sha256.as_deref(),
            )?
            .expect("GitHub update");
            self.held.insert(
                update.name.clone(),
                CatalogPin::github(&reference, before.root),
            );
        }
        for add in edit.add.iter().filter(|a| a.name.starts_with(PREFIX)) {
            let reference = reference(
                &add.name,
                add.version.as_deref(),
                add.commit.as_deref(),
                add.content_sha256.as_deref(),
            )?
            .expect("GitHub add");
            let pin = CatalogPin::github(&reference, true);
            if let Some(prior) = self
                .held
                .get(&add.name)
                .filter(|prior| !prior.same_content(&pin))
            {
                return Err(super::pin_conflict(
                    &add.name,
                    &prior.version,
                    pin.version,
                    "(root)".into(),
                ));
            }
            self.roots.insert(add.name.clone());
            self.held.insert(add.name.clone(), pin);
        }
        Ok(())
    }

    pub(super) fn extend_closure(
        &self,
        closure: &mut Vec<CatalogPin>,
        candidates: &Candidates,
    ) -> Result<BTreeMap<String, Vec<String>>, HandlerError> {
        let manifests = closure
            .iter()
            .map(|p| &candidates[&(p.name.clone(), p.version.clone())].0.manifest);
        let mut edges = BTreeMap::<String, Vec<String>>::new();
        let leaves = catalog_resolution::github_leaves(manifests, self.held.values())
            .map_err(crate::catalog_blob::CatalogError::from)?;
        for (leaf, parents) in leaves {
            for name in parents {
                edges.entry(name).or_default().push(leaf.name.clone());
            }
            if !self.roots.contains(&leaf.name) {
                closure.push(leaf);
            }
        }
        closure.extend(self.roots.iter().map(|name| self.held[name].clone()));
        closure.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(edges)
    }
}
