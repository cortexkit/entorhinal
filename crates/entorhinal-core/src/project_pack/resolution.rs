use super::{domain, trust_state, PackIdentity};
use crate::{
    catalog_blob::read_verified, shared_entry::decode_error, RegistryError, RegistryStore,
};
use entorhinal_catalog::{
    archive, record,
    resolver::{self, BodyRef, RefField, RegistryVersion, Root},
    sha256_hex,
    status::State,
    Kind,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{collections::BTreeMap, path::Path};

// These tables are local evidence, never part of a shared entry or snapshot.
pub(crate) const V42_PROJECT_PACK_RESOLUTION: &str = r#"
CREATE TABLE project_pack_resolution (
    pack_identity TEXT NOT NULL PRIMARY KEY,
    dependencies TEXT NOT NULL
);
CREATE TABLE project_pack_certification (
    name TEXT NOT NULL,
    version TEXT NOT NULL,
    kind TEXT NOT NULL,
    manifest_sha256 TEXT NOT NULL,
    archive_sha256 TEXT NOT NULL,
    publisher_fingerprint TEXT NOT NULL,
    PRIMARY KEY (name,version,kind,manifest_sha256,archive_sha256,publisher_fingerprint)
);
"#;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct Dependency {
    pub identity: PackIdentity,
    pub kind: Kind,
    pub role: Option<record::MemoryRole>,
}

impl Dependency {
    pub fn from_verified(package: &record::VerifiedPackage) -> Result<Self, RegistryError> {
        Ok(Self {
            identity: PackIdentity::from_package(package)?,
            kind: package.manifest.kind,
            role: package
                .manifest
                .memory_profile()
                .map_err(|e| domain("manifest_invalid", e.to_string()))?
                .map(|profile| profile.role),
        })
    }

    pub fn is_local(&self, folder: &Path) -> bool {
        let id = &self.identity;
        read_verified(folder, &id.archive_sha256).is_ok_and(|bytes| {
            archive::read(&bytes).is_ok_and(|files| {
                files.get("ck.json").is_some_and(|bytes| {
                    sha256_hex(bytes) == id.manifest_sha256
                        && record::parse_manifest(bytes).is_ok_and(|manifest| {
                            manifest.name == id.name
                                && manifest.version == id.version
                                && manifest.kind == self.kind
                                && manifest
                                    .memory_profile()
                                    .is_ok_and(|profile| profile.map(|p| p.role) == self.role)
                        })
                })
            })
        })
    }
}

fn key(pack: &PackIdentity) -> String {
    serde_json::to_string(pack).expect("pack identity contains only strings")
}

pub(crate) fn read_dependencies(
    conn: &Connection,
    pack: &PackIdentity,
) -> rusqlite::Result<Option<Vec<Dependency>>> {
    let text: Option<String> = conn
        .query_row(
            "SELECT dependencies FROM project_pack_resolution WHERE pack_identity=?1",
            [key(pack)],
            |r| r.get(0),
        )
        .optional()?;
    text.map(|text| serde_json::from_str(&text).map_err(decode_error))
        .transpose()
}

fn body_refs(manifest: &record::Manifest) -> Vec<BodyRef> {
    if manifest.kind != Kind::Persona {
        return Vec::new();
    }
    manifest.body["memory_profile"]
        .as_str()
        .map(|name| BodyRef {
            field: RefField::MemoryProfile,
            package: name.into(),
        })
        .into_iter()
        .chain(
            manifest.body["delegates_to"]
                .as_object()
                .into_iter()
                .flat_map(|refs| refs.values())
                .filter_map(|name| name.as_str())
                .map(|name| BodyRef {
                    field: RefField::DelegatesTo,
                    package: name.into(),
                }),
        )
        .collect()
}

impl RegistryStore {
    pub fn resolve_project_pack_dependencies(
        &self,
        root: &record::VerifiedPackage,
        candidates: &[(record::VerifiedPackage, bool)],
    ) -> Result<Vec<(Dependency, bool)>, RegistryError> {
        self.read(|conn| {
            Ok((|| {
                let mut registry = BTreeMap::<_, Vec<_>>::new();
                let mut verified = BTreeMap::new();
                for (package, first_party) in std::iter::once((root, false))
                    .chain(candidates.iter().map(|(package, fact)| (package, *fact)))
                {
                    let dep = Dependency::from_verified(package)?;
                    let is_root = dep.identity.name == root.record.name;
                    let trust = match trust_state(conn, &dep.identity) {
                        Ok(trust) => trust,
                        Err(RegistryError::Domain { code, .. })
                            if !is_root
                                && matches!(
                                    code.as_str(),
                                    "version_revoked" | "version_tombstoned"
                                ) =>
                        {
                            continue
                        }
                        Err(error) => return Err(error),
                    };
                    let status: entorhinal_catalog::status::StatusRecord =
                        serde_json::from_str(&trust.status).map_err(decode_error)?;
                    // An explicitly selected root can be withdrawn.
                    // Withdrawn versions are not candidates for new dependency picks.
                    let status = if is_root || status.state == State::Revoked {
                        State::Available
                    } else {
                        status.state
                    };
                    registry
                        .entry(dep.identity.name.clone())
                        .or_default()
                        .push(RegistryVersion {
                            version: dep.identity.version.clone(),
                            kind: dep.kind,
                            role: dep.role,
                            status,
                            requires: package.manifest.requires.clone(),
                            refs: body_refs(&package.manifest),
                        });
                    verified.insert(
                        (dep.identity.name.clone(), dep.identity.version.clone()),
                        (dep, first_party),
                    );
                }
                let subject = Root {
                    package: root.record.name.clone(),
                    range: format!("={}", root.record.version),
                };
                let picks = resolver::resolve_project_pack(&registry, &subject)
                    .map_err(|error| {
                        let detail = json!(error);
                        RegistryError::Domain {
                            code: detail["code"]
                                .as_str()
                                .unwrap_or("resolution_failed")
                                .into(),
                            message: "project pack dependency resolution refused".into(),
                            detail: Some(detail),
                        }
                    })?
                    .picks;
                Ok(picks
                    .into_iter()
                    .filter(|(name, _)| *name != subject.package)
                    .map(|key| {
                        verified
                            .remove(&key)
                            .expect("resolver only picks verified candidates")
                    })
                    .collect())
            })())
        })?
    }

    pub fn project_pack_dependencies(
        &self,
        pack: &PackIdentity,
    ) -> Result<Option<Vec<Dependency>>, RegistryError> {
        self.read(|conn| read_dependencies(conn, pack))
    }

    pub fn project_pack_needs_fetch(&self, pack: &PackIdentity) -> Result<bool, RegistryError> {
        let folder = self.store_folder();
        Ok(!pack.is_local(folder)
            || self
                .project_pack_dependencies(pack)?
                .is_none_or(|deps| deps.iter().any(|dependency| !dependency.is_local(folder))))
    }

    /// Record the closure and publisher facts after all selected contents have
    /// been verified. A later fetch repairs those same exact picks.
    pub fn record_project_pack_resolution(
        &self,
        pack: &PackIdentity,
        root_certified: bool,
        dependencies: &[(Dependency, bool)],
    ) -> Result<(), RegistryError> {
        let closure = dependencies.iter().map(|(dep, _)| dep).collect::<Vec<_>>();
        let closure = serde_json::to_string(&closure).map_err(decode_error)?;
        let changed = self
            .db
            .with_conn_fenced(|tx| {
                tx.execute(
                    "INSERT INTO project_pack_resolution(pack_identity,dependencies) VALUES(?1,?2)
                 ON CONFLICT(pack_identity) DO NOTHING",
                    params![key(pack), closure],
                )?;
                let mut insert = tx.prepare_cached(
                    "INSERT INTO project_pack_certification VALUES (?1,?2,?3,?4,?5,?6)
                 ON CONFLICT DO NOTHING",
                )?;
                let mut changed = false;
                let mut certify = |identity: &PackIdentity, kind: &str| -> rusqlite::Result<()> {
                    if identity.name.starts_with("@cortexkit/") {
                        changed |= insert.execute(params![
                            identity.name,
                            identity.version,
                            kind,
                            identity.manifest_sha256,
                            identity.archive_sha256,
                            identity.publisher_fingerprint
                        ])? != 0;
                    }
                    Ok(())
                };
                if root_certified {
                    certify(pack, "memory-profile")?;
                }
                for (dep, certified) in dependencies {
                    if *certified {
                        let kind = serde_json::to_value(dep.kind).map_err(decode_error)?;
                        certify(
                            &dep.identity,
                            kind.as_str().expect("kind serializes as string"),
                        )?;
                    }
                }
                Ok(changed)
            })
            .map_err(RegistryError::Store)?;
        if changed {
            // Exact certification can change the publisher shown in the
            // installed inventory even though no generation changed.
            self.notify_catalog_change();
        }
        Ok(())
    }
}
