//! Inventory of packages recorded in shared state, not of cached catalog blobs.

use rusqlite::{params, Connection};
use serde::Serialize;

use crate::{project_pack::PackIdentity, RegistryError, RegistryStore};

#[derive(Debug, Serialize)]
pub struct CatalogInstalled {
    packages: Vec<InstalledPackage>,
}

#[derive(Debug, Serialize)]
struct InstalledPackage {
    name: String,
    version: String,
    kind: String,
    publisher: Publisher,
    used_by: UsedBy,
}

#[derive(Debug, Serialize)]
pub(crate) struct Publisher {
    scope: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    first_party: Option<bool>,
}

impl Publisher {
    fn new(name: &str, certified: bool) -> Self {
        Self {
            scope: name.split_once('/').map_or("", |(scope, _)| scope).into(),
            first_party: certified.then_some(true),
        }
    }
}

// Agent generations and local project-pack verification both supply evidence
// for an exact package, not all versions or contents signed by the same key.
const CERTIFIED: &str = "certified(name, version, kind, manifest_sha256, archive_sha256,
                                 publisher_fingerprint) AS (
     SELECT json_extract(p.value, '$.name'), json_extract(p.value, '$.version'),
            json_extract(p.value, '$.kind'), json_extract(p.value, '$.manifest_sha256'),
            json_extract(p.value, '$.archive_sha256'), json_extract(f.value, '$.fingerprint')
       FROM catalog_generation g, json_each(g.publisher_facts) f, json_each(g.closure) p
      WHERE json_type(f.value, '$.first_party') = 'true'
        AND json_extract(f.value, '$.name') = json_extract(p.value, '$.name')
        AND json_extract(f.value, '$.fingerprint') = json_extract(p.value, '$.publisher_fingerprint')
     UNION ALL
     SELECT name, version, kind, manifest_sha256, archive_sha256, publisher_fingerprint
       FROM project_pack_certification
)";

pub(crate) fn publisher(
    conn: &Connection,
    id: &PackIdentity,
    kind: &str,
) -> rusqlite::Result<Publisher> {
    let certified = conn
        .prepare_cached(&format!(
            "WITH {CERTIFIED}
         SELECT EXISTS(SELECT 1 FROM certified WHERE name=?1 AND version=?2 AND kind=?3
                       AND manifest_sha256=?4 AND archive_sha256=?5 AND publisher_fingerprint=?6)"
        ))?
        .query_row(
            params![
                id.name,
                id.version,
                kind,
                id.manifest_sha256,
                id.archive_sha256,
                id.publisher_fingerprint
            ],
            |r| r.get(0),
        )?;
    Ok(Publisher::new(&id.name, certified))
}

#[derive(Debug, Default, Serialize)]
struct UsedBy {
    agents: Vec<String>,
    projects: Vec<String>,
}

impl RegistryStore {
    pub fn catalog_installed(&self) -> Result<CatalogInstalled, RegistryError> {
        self.read(read_installed)
    }
}

fn read_installed(conn: &Connection) -> rusqlite::Result<CatalogInstalled> {
    // Project packs can only be recorded from project-role memory profiles.
    // A generation supplies publisher evidence, never evidence of installation.
    let mut statement = conn.prepare(&format!(
        "WITH recorded(name, version, kind, manifest_sha256, archive_sha256,
                       publisher_fingerprint, agent_id, project_id) AS (
            SELECT p.name, p.version, p.kind, p.manifest_sha256, p.archive_sha256,
                   p.publisher_fingerprint, p.agent_id, NULL
              FROM catalog_pin p JOIN agent a ON a.agent_id = p.agent_id
             WHERE a.terminal_reason IS NULL
            UNION ALL
            SELECT name, version, 'memory-profile', manifest_sha256, archive_sha256,
                   publisher_fingerprint, NULL, project_id
              FROM project_pack
          ), {CERTIFIED}
         SELECT r.name, r.version, r.kind, r.agent_id, r.project_id, c.name IS NOT NULL
           FROM recorded r LEFT JOIN (SELECT DISTINCT * FROM certified) c
          USING (name, version, kind, manifest_sha256, archive_sha256, publisher_fingerprint)
          ORDER BY r.name, r.version, r.kind, r.agent_id, r.project_id",
    ))?;
    let mut rows = statement.query([])?;
    let mut packages: Vec<InstalledPackage> = Vec::new();
    while let Some(row) = rows.next()? {
        let name: String = row.get(0)?;
        let version: String = row.get(1)?;
        let kind: String = row.get(2)?;
        let agent: Option<String> = row.get(3)?;
        let project: Option<String> = row.get(4)?;
        let certified: bool = row.get(5)?;
        let package = match packages.last_mut() {
            Some(package)
                if package.name == name && package.version == version && package.kind == kind =>
            {
                package
            }
            _ => {
                let publisher = Publisher::new(&name, certified);
                packages.push(InstalledPackage {
                    name,
                    version,
                    kind,
                    publisher,
                    used_by: UsedBy::default(),
                });
                packages.last_mut().expect("package just appended")
            }
        };
        // Separate records can disagree on the exact contents or publisher of
        // one version. A badge must not vouch for a record with no evidence.
        if !certified {
            package.publisher.first_party = None;
        }
        if let Some(agent) = agent {
            package.used_by.agents.push(agent);
        }
        if let Some(project) = project {
            package.used_by.projects.push(project);
        }
    }
    Ok(CatalogInstalled { packages })
}
