//! First-record selection and the shared write for signed project defaults.

use super::*;
use crate::catalog_defaults;
use entorhinal_catalog::defaults::held_mapping;

pub const SET_DEFAULT: &str = "project.set_default_pack";

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DefaultRequest {
    pub request_key: String,
    pub project_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct SeedProject {
    pub project_id: String,
    pub project_name: String,
    pub domain: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DefaultTarget {
    pub project: SeedProject,
    pub registry_url: String,
    pub pack_name: String,
}

pub enum DefaultPrecheck {
    Cached(Vec<u8>),
    Resolve(DefaultTarget),
}

pub fn no_default() -> RegistryError {
    domain(
        "no_default_pack",
        "no eligible default pack for the project domain",
    )
}

fn target(conn: &Connection, id: &str) -> Result<DefaultTarget, RegistryError> {
    let project = project(conn, id)?;
    if project.pack.is_some() {
        return Err(domain(
            "pack_already_set",
            "project already has a pack record",
        ));
    }
    let domain_name = project
        .domain
        .ok_or_else(|| domain("no_domain", "project has no domain"))?;
    let registry_url = catalog_defaults::selected_registry(conn)?.ok_or_else(no_default)?;
    let held = catalog_defaults::held(conn, &registry_url)?.ok_or_else(no_default)?;
    let pack_name = held_mapping(&held.canonical)
        .map_err(decode_error)?
        .remove(&domain_name)
        .filter(|name| name.starts_with("@cortexkit/"))
        .ok_or_else(no_default)?;
    Ok(DefaultTarget {
        project: SeedProject {
            project_id: id.into(),
            project_name: project.name,
            domain: domain_name,
        },
        registry_url,
        pack_name,
    })
}

impl RegistryStore {
    pub fn project_default_target(&self, id: &str) -> Result<DefaultTarget, RegistryError> {
        self.read(|conn| Ok(target(conn, id)))?
    }

    pub fn pack_seed_projects(&self) -> Result<Vec<SeedProject>, RegistryError> {
        self.read(|conn| {
            conn.prepare(
                "SELECT p.project_id,p.name,p.domain FROM project p
                 LEFT JOIN project_pack pp USING(project_id)
                 WHERE p.domain IS NOT NULL AND pp.project_id IS NULL ORDER BY p.project_id",
            )?
            .query_map([], |row| {
                Ok(SeedProject {
                    project_id: row.get(0)?,
                    project_name: row.get(1)?,
                    domain: row.get(2)?,
                })
            })?
            .collect()
        })
    }

    pub fn precheck_project_default(
        &self,
        req: &DefaultRequest,
    ) -> Result<DefaultPrecheck, RegistryError> {
        let request = Request::Default(req.clone());
        request.validate()?;
        self.read(|conn| {
            Ok((|| {
                if let Some(bytes) = request.cache(conn)? {
                    return Ok(DefaultPrecheck::Cached(bytes));
                }
                Ok(DefaultPrecheck::Resolve(target(conn, &req.project_id)?))
            })())
        })?
    }
}

impl JournalWriter<'_> {
    pub fn write_project_default(
        &self,
        req: &DefaultRequest,
        planned: &DefaultTarget,
        pack: &PackIdentity,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        if !matches!(self.principal, "direct" | "reserved:prefrontal") {
            return Err(domain(
                "write_not_permitted",
                "caller cannot record project defaults",
            ));
        }
        let request = Request::Default(req.clone());
        request.validate()?;
        self.mutation_checked(
            SET_OP,
            Some(request.key()),
            |tx| request.cache(tx).map(|_| ()),
            |tx| {
                let current = target(tx, &req.project_id)?;
                // Recheck the record, domain, mapping and pack status while recording the pin.
                if current != *planned || pack.name != current.pack_name {
                    return Err(no_default());
                }
                pack.validate()?;
                if !pack.is_local(self.store_folder()) {
                    return Err(no_default());
                }
                if trust_state(tx, pack)
                    .map_err(|error| match error {
                        RegistryError::Domain { .. } => no_default(),
                        other => other,
                    })?
                    .registry
                    .url
                    != current.registry_url
                {
                    return Err(no_default());
                }
                let entry = PackEntry {
                    op: SET_OP.into(),
                    project_id: req.project_id.clone(),
                    pack: Some(pack.clone()),
                    set_at_ms: now,
                    set_by: SET_DEFAULT.into(),
                };
                let value = reply(tx, &req.project_id, Some(pack), true)?;
                let mut action =
                    record_change(tx, &entry, self.principal, Some(request.key()), value)?;
                action.payload["pack_request"] = json!(request);
                Ok(action)
            },
        )
    }
}
