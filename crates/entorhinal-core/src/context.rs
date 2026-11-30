//! Memory context answers are assembled on the read-only connection in one WAL
//! transaction. Filesystem resolution delegates to `RegistryStore::resolve_in`,
//! the same implementation used by `RegistryStore::resolve`.
use crate::{
    agent,
    claim_cache::agent_where_in,
    memory::load_document,
    project_pack::{self, PackIdentity},
    RegistryError, RegistryStore,
};
use entorhinal_catalog::sha256_hex;
use rusqlite::{Connection, OptionalExtension};
use serde_json::{json, Value};

fn stamp(store: &RegistryStore, conn: &Connection, incarnation: &str) -> rusqlite::Result<Value> {
    let log_position: i64 = conn.query_row("SELECT CASE WHEN state='disabled' THEN 0 ELSE last_applied_position END FROM identity_log_state WHERE id=1", [], |r|r.get(0))?;
    Ok(
        json!({"incarnation":incarnation,"generation":store.generation_from_connection(conn)?,"logPosition":log_position}),
    )
}
impl RegistryStore {
    pub fn context_project(&self, folder: &str, incarnation: &str) -> Result<Value, RegistryError> {
        // Read the folder's checkout facts from disk before the snapshot, as
        // `resolve` does, so no reader waits on the filesystem.
        let (path, mut checkouts) = self.resolve_path(folder, None)?;
        self.read_with_checkouts(&mut checkouts, |conn, checkouts| {
            self.context_project_in(conn, &path, checkouts, incarnation)
        })
    }
    fn context_project_in(
        &self,
        conn: &Connection,
        path: &crate::ResolvePath,
        checkouts: &crate::binding::Checkouts,
        incarnation: &str,
    ) -> Result<Value, RegistryError> {
        let resolved = self.resolve_in(conn, path, None, checkouts)?;
        #[cfg(test)]
        checkpoint();
        let domain: Option<Option<String>> = conn
            .query_row(
                "SELECT domain FROM project WHERE project_id=?1",
                [&resolved.project_id],
                |r| r.get(0),
            )
            .optional()?;
        let project_id = domain.as_ref().map(|_| &resolved.project_id);
        let workspace = resolved.workspace_id.as_deref();
        let document = workspace.map(|w| load_document(conn,w,None)).transpose()?.flatten().map(|d| json!({"revision":d.revision,"sha256":d.sha256,"charter_bytes":d.charter.len(),"document_bytes":d.document.len()}));
        let members_digest = workspace.map(|w| {
            let ids = conn.prepare("SELECT project_id FROM project_workspace WHERE workspace_id=?1 ORDER BY project_id COLLATE BINARY")?.query_map([w],|r|r.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            Ok::<_,rusqlite::Error>(sha256_hex(ids.join("\n")))
        }).transpose()?;
        Ok(
            json!({"project_id":project_id,"workspace_id":workspace,"domain":domain.flatten(),"via":resolved.via,"document":document,"members_digest":members_digest,"stamp":stamp(self,conn,incarnation)?}),
        )
    }
    pub fn context_session(
        &self,
        agent_id: &str,
        incarnation: &str,
    ) -> Result<Value, RegistryError> {
        let (mut reply, pack) =
            self.read(|conn| Ok(self.context_session_in(conn, agent_id, incarnation)))??;
        // The identity and status come from one snapshot. Checking the archive
        // must not hold the read connection while the filesystem responds.
        if let Some(pack) = pack {
            reply["project_pack"]["local"] = json!(pack.is_local(self.store_folder()));
        }
        Ok(reply)
    }
    fn context_session_in(
        &self,
        conn: &Connection,
        id: &str,
        incarnation: &str,
    ) -> Result<(Value, Option<PackIdentity>), RegistryError> {
        let whereabouts = agent_where_in(conn, id, self.is_foreign())?;
        #[cfg(test)]
        checkpoint();
        let agent = agent::resolve_agent_in(conn, id, self.generation_from_connection(conn)?)?;
        let generations = conn.prepare("SELECT generation_id,state FROM catalog_generation WHERE agent_id=?1 AND state IN ('active','degraded','ready') ORDER BY created_at_ms,generation_id")?.query_map([id],|r| Ok(json!({"generation_id":r.get::<_,String>(0)?,"state":r.get::<_,String>(1)?})))?.collect::<rusqlite::Result<Vec<_>>>()?;
        let mut pins = conn.prepare("SELECT name,version,kind,manifest_sha256,archive_sha256,publisher_fingerprint,role FROM catalog_pin WHERE agent_id=?1 AND kind IN ('memory-profile','persona','flow') ORDER BY name COLLATE BINARY")?.query_map([id], |r| {
            let mut pin = json!({"name":r.get::<_,String>(0)?,"version":r.get::<_,String>(1)?,"kind":r.get::<_,String>(2)?,"manifest_sha256":r.get::<_,String>(3)?,"archive_sha256":r.get::<_,String>(4)?,"publisher_fingerprint":r.get::<_,String>(5)?});
            if let Some(role) = r.get::<_,Option<String>>(6)? {
                pin["role"] = json!(role);
            }
            Ok(pin)
        })?.collect::<rusqlite::Result<Vec<_>>>()?;
        // Each pin carries the registry status entorhinal holds for its exact
        // version, from this same read, so a reader polling this reply sees a
        // revocation as soon as entorhinal has accepted it. `blocked` is
        // entorhinal's own judgement (a revocation only blocks versions
        // published inside its compromise window), so readers needn't redo it.
        // No status record yet reads as null rather than a guessed state.
        for pin in &mut pins {
            pin["status"] = package_status(
                conn,
                pin["name"].as_str().unwrap(),
                pin["version"].as_str().unwrap(),
            )?;
            if pin["kind"] == "flow" && !pin["status"].is_null() {
                if let Some(since) = crate::catalog_freshness::stale_since(
                    conn,
                    pin["name"].as_str().unwrap(),
                    pin["version"].as_str().unwrap(),
                )? {
                    pin["status"]["stale_since_ms"] = json!(since);
                }
            }
        }
        let mut reply = json!({"agent":agent,"catalog_generations":generations,"pins":pins,"where":whereabouts,"stamp":stamp(self,conn,incarnation)?});
        let project_id = agent::load_row(conn, id)?
            .filter(|row| matches!(row.role.as_str(), "head" | "hiree"))
            .and_then(|row| row.project_id);
        let mut pack = None;
        if let Some(project_id) = project_id {
            pack = project_pack::read(conn, &project_id)?;
            reply["project_pack"] = match &pack {
                None => json!({"project_id":project_id,"state":"unset"}),
                Some(pack) => json!({
                    "project_id":project_id,"state":"set","pack":pack,
                    "status":package_status(conn, &pack.name, &pack.version)?,
                }),
            };
        }
        Ok((reply, pack))
    }
}

pub(crate) fn package_status(
    conn: &Connection,
    name: &str,
    version: &str,
) -> Result<Value, RegistryError> {
    let canonical: Option<String> = conn
        .query_row(
            "SELECT canonical FROM catalog_status WHERE name=?1 AND version=?2",
            [name, version],
            |r| r.get(0),
        )
        .optional()?;
    let status = canonical
        .map(|text| serde_json::from_str::<Value>(&text))
        .transpose()
        .map_err(|e| RegistryError::Domain {
            code: "store_corrupt".into(),
            message: format!("stored catalog status is not JSON: {e}"),
            detail: None,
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
