//! Inventory of packages recorded in shared state, not of cached catalog blobs.

use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{params, Connection};
use serde::Serialize;

use crate::{catalog_use::Membership, project_pack::PackIdentity, RegistryError, RegistryStore};

#[derive(Debug, Serialize)]
pub struct CatalogInstalled {
    packages: Vec<InstalledPackage>,
}

#[derive(Debug, Serialize)]
struct InstalledPackage {
    name: String,
    version: String,
    kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    publisher: Option<Publisher>,
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    github: Option<crate::catalog_pin_source::GithubSource>,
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

// Install generations and local project-pack verification both supply evidence
// for an exact package, not all versions or contents signed by the same key.
const CERTIFIED: &str = "certified(name, version, kind, manifest_sha256, archive_sha256,
                                 publisher_fingerprint) AS (
     SELECT json_extract(p.value, '$.name'), json_extract(p.value, '$.version'),
            json_extract(p.value, '$.kind'), json_extract(p.value, '$.manifest_sha256'),
            json_extract(p.value, '$.archive_sha256'), json_extract(f.value, '$.fingerprint')
       FROM catalog_generation g, json_each(g.publisher_facts) f, json_each(g.closure) p
      WHERE g.target = 'install' AND json_type(f.value, '$.first_party') = 'true'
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
    agents: BTreeSet<String>,
    projects: BTreeSet<String>,
    computer: BTreeSet<String>,
}

impl RegistryStore {
    pub fn catalog_installed(
        &self,
        membership: Membership<'_>,
    ) -> Result<CatalogInstalled, RegistryError> {
        self.read(|conn| read_installed(conn, membership))
    }
}

fn read_installed(
    conn: &Connection,
    membership: Membership<'_>,
) -> rusqlite::Result<CatalogInstalled> {
    let members = membership.at(conn)?;
    let mut uses = BTreeMap::<String, UsedBy>::new();
    let mut statement =
        conn.prepare("SELECT package,user_kind,user_id FROM catalog_use WHERE user_kind<>'kind'")?;
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        let package = uses.entry(row.get(0)?).or_default();
        let id: String = row.get(2)?;
        match row.get_ref(1)?.as_str()? {
            "agent" => {
                package.agents.insert(id);
            }
            "project" => {
                package.projects.insert(id);
            }
            "computer" if members.contains(&id) => {
                package.computer.insert(id);
            }
            _ => (),
        }
    }
    let packages = crate::catalog_install_target::read(conn)?
        .closure
        .iter()
        .map(|pin| {
            let kind = crate::catalog_install_target::root_kind_name(pin.kind);
            Ok(InstalledPackage {
                publisher: pin
                    .source
                    .catalog()
                    .map(|_| publisher(conn, &PackIdentity::from_pin(pin), kind))
                    .transpose()?,
                github: pin.source.github().cloned(),
                used_by: uses.remove(&pin.name).unwrap_or_default(),
                name: pin.name.clone(),
                version: pin.version.clone(),
                kind: kind.into(),
            })
        })
        .collect::<rusqlite::Result<_>>()?;
    Ok(CatalogInstalled { packages })
}
