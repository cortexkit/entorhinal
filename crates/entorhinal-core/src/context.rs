//! Memory context answers are assembled on the read-only connection in one WAL
//! transaction. Filesystem resolution delegates to `RegistryStore::resolve_in`,
//! the same implementation used by `RegistryStore::resolve`.
use crate::{
    agent,
    catalog_agent::CatalogPin,
    catalog_install_target::{self, InstallGenerationFacts},
    catalog_installed::Certified,
    claim_cache::{agent_where_in, AgentWhereSource},
    project_pack::{self, Dependency, PackIdentity, StoredPack},
    RegistryError, RegistryStore,
};
use entorhinal_catalog::{record::MemoryRole, sha256_hex, Kind};
use rusqlite::{Connection, OptionalExtension};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

struct ActiveInstall {
    closure: Vec<CatalogPin>,
    requires: BTreeMap<String, Vec<String>>,
}

impl ActiveInstall {
    fn read(conn: &Connection) -> rusqlite::Result<Option<Self>> {
        let row: Option<(String, String)> = conn.query_row(
            "SELECT closure,install_pins FROM catalog_generation WHERE target='install' AND state IN ('active','degraded') ORDER BY created_at_ms DESC,generation_id DESC LIMIT 1",
            [], |r| Ok((r.get(0)?, r.get(1)?)),
        ).optional()?;
        row.map(|(closure, facts)| {
            let decode = crate::shared_entry::decode_error;
            let facts: InstallGenerationFacts = serde_json::from_str(&facts).map_err(decode)?;
            Ok(Self {
                closure: serde_json::from_str(&closure).map_err(decode)?,
                requires: facts.requires,
            })
        })
        .transpose()
    }

    fn subclosure(&self, name: &str) -> BTreeSet<&str> {
        let mut reached = BTreeSet::new();
        let mut pending = self
            .requires
            .get(name)
            .into_iter()
            .flatten()
            .map(String::as_str)
            .collect::<Vec<_>>();
        while let Some(next) = pending.pop() {
            if next != name && reached.insert(next) {
                pending.extend(
                    self.requires
                        .get(next)
                        .into_iter()
                        .flatten()
                        .map(String::as_str),
                );
            }
        }
        reached
    }

    fn agent_pins(&self, conn: &Connection, agent: &str) -> rusqlite::Result<Vec<&CatalogPin>> {
        let rows = conn.prepare("SELECT package,owner FROM catalog_use WHERE user_kind='agent' AND user_id=?1 AND owner IN ('prefrontal','basal')")?
            .query_map([agent], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
            .collect::<rusqlite::Result<BTreeSet<_>>>()?;
        let mut names = BTreeSet::new();
        for pin in &self.closure {
            let owner = match pin.kind {
                Kind::Persona => "prefrontal",
                Kind::Flow => "basal",
                _ => continue,
            };
            if rows.contains(&(pin.name.clone(), owner.into())) {
                names.insert(pin.name.as_str());
                if pin.kind == Kind::Persona {
                    let profiles = self.subclosure(&pin.name);
                    names.extend(
                        self.closure
                            .iter()
                            .filter(|dep| {
                                matches!(dep.role, Some(MemoryRole::Agent | MemoryRole::Base))
                                    && profiles.contains(dep.name.as_str())
                            })
                            .map(|dep| dep.name.as_str()),
                    );
                }
            }
        }
        let mut pins: Vec<_> = self
            .closure
            .iter()
            .filter(|pin| names.contains(pin.name.as_str()))
            .collect();
        pins.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        Ok(pins)
    }
}

struct LocalPack {
    identity: PackIdentity,
    dependencies: Option<Vec<Dependency>>,
}

fn stamp(store: &RegistryStore, conn: &Connection, incarnation: &str) -> rusqlite::Result<Value> {
    let log_position: i64 = conn.query_row("SELECT CASE WHEN state='disabled' THEN 0 ELSE last_applied_position END FROM identity_log_state WHERE id=1", [], |r|r.get(0))?;
    Ok(
        json!({"incarnation":incarnation,"generation":store.generation_from_connection(conn)?,"logPosition":log_position}),
    )
}
impl RegistryStore {
    pub fn context_project(&self, folder: &str, incarnation: &str) -> Result<Value, RegistryError> {
        self.context_project_with_options(folder, incarnation, false)
    }

    pub fn context_project_with_options(
        &self,
        folder: &str,
        incarnation: &str,
        include_unmanaged: bool,
    ) -> Result<Value, RegistryError> {
        // Read the folder's checkout facts from disk before the snapshot, as
        // `resolve` does, so no reader waits on the filesystem.
        let (path, mut checkouts) = self.resolve_path(folder, None)?;
        let (mut reply, pack) = self.read_with_checkouts(&mut checkouts, |conn, checkouts| {
            self.context_project_in(conn, &path, checkouts, incarnation, include_unmanaged)
        })?;
        self.add_pack_locality(&mut reply, pack);
        Ok(reply)
    }
    fn context_project_in(
        &self,
        conn: &Connection,
        path: &crate::ResolvePath,
        checkouts: &crate::binding::Checkouts,
        incarnation: &str,
        include_unmanaged: bool,
    ) -> Result<(Value, Option<LocalPack>), RegistryError> {
        let resolved =
            self.resolve_with_options_in(conn, path, None, checkouts, include_unmanaged)?;
        #[cfg(test)]
        checkpoint();
        if resolved.unmanaged == Some(true) {
            return Ok((
                json!({"project_id":resolved.project_id,"workspace_id":null,"domain":null,"via":resolved.via,"members_digest":null,"unmanaged":true,"stamp":stamp(self,conn,incarnation)?}),
                None,
            ));
        }
        let domain: Option<Option<String>> = conn
            .query_row(
                "SELECT domain FROM project WHERE project_id=?1",
                [&resolved.project_id],
                |r| r.get(0),
            )
            .optional()?;
        let project_id = domain.as_ref().map(|_| &resolved.project_id);
        let workspace = resolved.workspace_id.as_deref();
        let members_digest = workspace.map(|w| {
            let ids = conn.prepare("SELECT project_id FROM project_workspace WHERE workspace_id=?1 ORDER BY project_id COLLATE BINARY")?.query_map([w],|r|r.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            Ok::<_,rusqlite::Error>(sha256_hex(ids.join("\n")))
        }).transpose()?;
        // Workspace documents were removed, so new context.project replies omit
        // the document member. The shared identity decoder still reads the null
        // or metadata object in older replies.
        let mut reply = json!({"project_id":project_id,"workspace_id":workspace,"domain":domain.flatten(),"via":resolved.via,"members_digest":members_digest,"stamp":stamp(self,conn,incarnation)?});
        let active = ActiveInstall::read(conn)?;
        let pack = add_project_pack(
            conn,
            &mut reply,
            project_id.map(String::as_str),
            active.as_ref(),
        )?;
        Ok((reply, pack))
    }
    pub fn context_session(
        &self,
        agent_id: &str,
        incarnation: &str,
    ) -> Result<Value, RegistryError> {
        self.context_session_from(agent_id, incarnation, AgentWhereSource::Local)
    }

    pub fn context_session_from(
        &self,
        agent_id: &str,
        incarnation: &str,
        source: AgentWhereSource<'_>,
    ) -> Result<Value, RegistryError> {
        let (mut reply, pack) =
            self.read(|conn| Ok(self.context_session_in(conn, agent_id, incarnation, source)))??;
        self.add_pack_locality(&mut reply, pack);
        Ok(reply)
    }

    fn add_pack_locality(&self, reply: &mut Value, pack: Option<LocalPack>) {
        // The identity and status come from one snapshot. Checking the archive
        // must not hold the read connection while the filesystem responds.
        if let Some(pack) = pack {
            let folder = self.store_folder();
            let entry = &mut reply["project_pack"];
            entry["local"] = json!(pack.identity.is_local(folder));
            if let Some(dependencies) = pack.dependencies {
                for (i, dependency) in dependencies.iter().enumerate() {
                    entry["dependencies"][i]["local"] = json!(dependency.is_local(folder));
                }
            }
        }
    }
    fn context_session_in(
        &self,
        conn: &Connection,
        id: &str,
        incarnation: &str,
        source: AgentWhereSource<'_>,
    ) -> Result<(Value, Option<LocalPack>), RegistryError> {
        let whereabouts = agent_where_in(conn, id, self.is_foreign(), source)?;
        #[cfg(test)]
        checkpoint();
        let agent = agent::resolve_agent_in(conn, id, self.generation_from_connection(conn)?)?;
        let generations = conn.prepare("SELECT generation_id,state FROM catalog_generation WHERE target='install' AND state IN ('active','degraded','ready') ORDER BY created_at_ms,generation_id")?.query_map([],|r| Ok(json!({"generation_id":r.get::<_,String>(0)?,"state":r.get::<_,String>(1)?})))?.collect::<rusqlite::Result<Vec<_>>>()?;
        let active = ActiveInstall::read(conn)?;
        let held_pins = active
            .as_ref()
            .map(|install| install.agent_pins(conn, id))
            .transpose()?
            .unwrap_or_default();
        // Each pin carries the registry status entorhinal holds for its exact
        // version, from this same read, so a reader polling this reply sees a
        // revocation as soon as entorhinal has accepted it. `blocked` is
        // entorhinal's own judgement (a revocation only blocks versions
        // published inside its compromise window), so readers needn't redo it.
        // No status record yet reads as null rather than a guessed state.
        let mut pins = Vec::with_capacity(held_pins.len());
        // Read only when a held pin needs a publisher label, then reuse it.
        let mut certified = None;
        for held in held_pins {
            if held.source.github().is_some() {
                continue;
            }
            let identity = PackIdentity::from_pin(held);
            let kind = json!(held.kind);
            let mut pin = json!(identity);
            pin["kind"] = kind.clone();
            if let Some(role) = held.role {
                pin["role"] = json!(role);
            }
            pin["status"] = package_status(conn, &identity)?;
            if kind == "memory-profile" || kind == "persona" {
                if certified.is_none() {
                    certified = Some(Certified::read(conn)?);
                }
                let certified = certified.as_ref().expect("certified set read above");
                pin["publisher"] = json!(certified
                    .publisher(&identity, kind.as_str().expect("kind serializes as string")));
            }
            if kind == "flow" && !pin["status"].is_null() {
                if let Some(since) =
                    crate::catalog_freshness::stale_since(conn, &identity.name, &identity.version)?
                {
                    pin["status"]["stale_since_ms"] = json!(since);
                }
            }
            pins.push(pin);
        }
        let mut reply = json!({"agent":agent,"catalog_generations":generations,"pins":pins,"where":whereabouts,"stamp":stamp(self,conn,incarnation)?});
        let project_id = agent::load_row(conn, id)?
            .filter(|row| matches!(row.role.as_str(), "head" | "hiree"))
            .and_then(|row| row.project_id);
        let pack = add_project_pack(conn, &mut reply, project_id.as_deref(), active.as_ref())?;
        Ok((reply, pack))
    }
}

fn add_project_pack(
    conn: &Connection,
    reply: &mut Value,
    project_id: Option<&str>,
    active: Option<&ActiveInstall>,
) -> Result<Option<LocalPack>, RegistryError> {
    let Some(project_id) = project_id else {
        return Ok(None);
    };
    let pack = match project_pack::stored(conn, project_id)? {
        Some((StoredPack::Legacy(identity), ..)) => {
            let dependencies = project_pack::read_dependencies(conn, &identity)?;
            Some((identity, dependencies))
        }
        Some((StoredPack::Name(name), ..)) => {
            if let Some((active, pin)) = active.and_then(|active| {
                active
                    .closure
                    .iter()
                    .find(|pin| pin.name == name)
                    .map(|pin| (active, pin))
            }) {
                let reached = active.subclosure(&name);
                let mut dependencies: Vec<_> = active
                    .closure
                    .iter()
                    .filter(|p| reached.contains(p.name.as_str()) && p.source.catalog().is_some())
                    .map(|p| Dependency {
                        identity: PackIdentity::from_pin(p),
                        kind: p.kind,
                        role: p.role,
                    })
                    .collect();
                dependencies.sort_unstable_by(|a, b| a.identity.name.cmp(&b.identity.name));
                Some((PackIdentity::from_pin(pin), Some(dependencies)))
            } else if let Some(pin) = catalog_install_target::read(conn)?
                .closure
                .iter()
                .find(|pin| pin.name == name)
            {
                // The install lock has exact picks but no dependency edges.
                // Reuse any closure cached under the pack's exact identity.
                let identity = PackIdentity::from_pin(pin);
                let dependencies = project_pack::read_dependencies(conn, &identity)?;
                Some((identity, dependencies))
            } else {
                None
            }
        }
        _ => None,
    };
    let Some((identity, dependencies)) = pack else {
        reply["project_pack"] = json!({"project_id":project_id,"state":"unset"});
        return Ok(None);
    };
    let mut pack = json!(identity);
    let certified = Certified::read(conn)?;
    pack["publisher"] = json!(certified.publisher(&identity, "memory-profile"));
    let mut entry = json!({
        "project_id":project_id,"state":"set","pack":pack,
        "status":package_status(conn, &identity)?,
    });
    if let Some(dependencies) = &dependencies {
        let rows = dependencies
            .iter()
            .map(|dependency| {
                let mut row = json!(dependency.identity);
                let kind = json!(dependency.kind);
                row["publisher"] = json!(certified.publisher(
                    &dependency.identity,
                    kind.as_str().expect("kind serializes as string")
                ));
                if let Some(role) = dependency.role {
                    row["role"] = json!(role);
                }
                row
            })
            .collect::<Vec<_>>();
        entry["dependencies"] = json!(rows);
    }
    reply["project_pack"] = entry;
    Ok(Some(LocalPack {
        identity,
        dependencies,
    }))
}

pub(crate) fn package_status(
    conn: &Connection,
    pack: &PackIdentity,
) -> Result<Value, RegistryError> {
    let status =
        crate::catalog_trust::effective_status(conn, pack).map_err(|error| match error {
            rusqlite::Error::ToSqlConversionFailure(cause) if cause.is::<serde_json::Error>() => {
                RegistryError::Domain {
                    code: "store_corrupt".into(),
                    message: format!("stored catalog status is not JSON: {cause}"),
                    detail: None,
                }
            }
            other => other.into(),
        })?;
    Ok(match status {
        Some(status) => {
            json!({"state":status["state"],"blocked":crate::catalog_agent::status_blocks(&status)})
        }
        None => Value::Null,
    })
}

#[cfg(test)]
thread_local! {
    pub(crate) static CHECKPOINT: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
}
#[cfg(test)]
fn checkpoint() {
    let callback = CHECKPOINT.with(|c| c.borrow_mut().take());
    if let Some(callback) = callback {
        callback();
    }
}
