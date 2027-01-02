use crate::{catalog_blob::read_verified, catalog_defaults, shared_entry::decode_error};
use crate::{RegistryError, RegistryStore};
use entorhinal_catalog::{defaults::held_defaults, record};
use rusqlite::OptionalExtension;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Serialize)]
pub struct ProjectKind {
    domain: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    default_pack: Option<DefaultPack>,
    #[serde(skip_serializing_if = "Option::is_none")]
    title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    summary: Option<String>,
    sources: Vec<&'static str>,
}

#[derive(Serialize)]
struct DefaultPack {
    name: String,
}

#[derive(Deserialize, Serialize)]
pub struct KindSeedProject {
    pub project_id: String,
    pub project_name: String,
}

impl RegistryStore {
    pub fn project_domain(&self, id: &str) -> Result<Option<String>, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT domain FROM project WHERE project_id=?1",
                [id],
                |row| row.get(0),
            )
            .optional()
        })?
        .ok_or_else(|| crate::mutations::domain("project_unknown", id))
    }

    /// The title of a kind of project in the Catalog's signed list of defaults.
    pub fn project_kind_title(&self, domain: &str) -> Result<Option<String>, RegistryError> {
        self.read(|conn| {
            let held = catalog_defaults::selected_registry(conn)?
                .map(|url| catalog_defaults::held(conn, &url))
                .transpose()?
                .flatten();
            held.map(|held| {
                Ok(held_defaults(&held.canonical)
                    .map_err(decode_error)?
                    .titles
                    .remove(domain))
            })
            .transpose()
            .map(Option::flatten)
        })
    }

    /// Recorded packs contribute kinds only when their local manifest matches
    /// the package identity. A name-only project assignment takes that
    /// identity from the install lock. Unrecorded downloads do not count.
    pub fn project_kinds(&self) -> Result<Vec<ProjectKind>, RegistryError> {
        let (defaults, manifests) = self.read(|conn| {
            let defaults = catalog_defaults::selected_registry(conn)?
                .map(|url| catalog_defaults::held(conn, &url))
                .transpose()?
                .flatten();
            let manifests = conn
                .prepare(
                    "SELECT name, json_extract(pin,'$.version'), json_extract(pin,'$.manifest_sha256')
                     FROM catalog_install_lock WHERE json_extract(pin,'$.kind')='memory-profile'",
                )?
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok((defaults, manifests))
        })?;
        let mut kinds = BTreeMap::new();
        if let Some(held) = defaults {
            let mut statement = held_defaults(&held.canonical).map_err(decode_error)?;
            for (domain, name) in statement.defaults {
                kinds.insert(
                    domain.clone(),
                    ProjectKind {
                        title: statement.titles.remove(&domain),
                        summary: statement.summaries.remove(&domain),
                        domain,
                        default_pack: Some(DefaultPack { name }),
                        sources: vec!["defaults"],
                    },
                );
            }
        }
        let mut installed = BTreeSet::new();
        for (name, version, digest) in manifests {
            let Ok(bytes) = read_verified(self.store_folder(), &digest) else {
                continue;
            };
            let Ok(manifest) = record::parse_manifest(&bytes) else {
                continue;
            };
            if manifest.name != name || manifest.version != version {
                continue;
            }
            if manifest.memory_profile().is_ok_and(|profile| {
                profile.is_some_and(|profile| profile.role == record::MemoryRole::Project)
            }) {
                installed.extend(
                    manifest.body["serves"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(serde_json::Value::as_str)
                        .filter(|domain| validate_domain(domain).is_ok())
                        .map(str::to_owned),
                );
            }
        }
        for domain in installed {
            kinds
                .entry(domain.clone())
                .or_insert(ProjectKind {
                    domain,
                    default_pack: None,
                    title: None,
                    summary: None,
                    sources: vec![],
                })
                .sources
                .push("installed");
        }
        Ok(kinds.into_values().collect())
    }

    pub fn kind_seed_projects(&self) -> Result<Vec<KindSeedProject>, RegistryError> {
        self.read(|conn| {
            conn.prepare(
                "SELECT project_id,name FROM project WHERE domain IS NULL ORDER BY project_id",
            )?
            .query_map([], |row| {
                Ok(KindSeedProject {
                    project_id: row.get(0)?,
                    project_name: row.get(1)?,
                })
            })?
            .collect()
        })
    }
}

pub fn validate_domain(domain: &str) -> Result<(), RegistryError> {
    crate::memory::validate_domain(Some(domain))
}
