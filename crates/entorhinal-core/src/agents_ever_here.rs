use rusqlite::{params, Connection, OptionalExtension};

use crate::{mutations::domain, RegistryError, RegistryStore};

#[cfg(test)]
mod tests;

impl RegistryStore {
    pub fn agents_ever_here(&self, machine: Option<&str>) -> Result<bool, RegistryError> {
        if self.is_foreign() {
            return Err(foreign());
        }
        self.read(|conn| Ok(ever_here(conn, machine)))?
    }
}

fn foreign() -> RegistryError {
    domain(
        "store_from_another_machine",
        "the store is from another computer",
    )
}

fn unknown() -> RegistryError {
    domain(
        "residence_history_unknown",
        "the store does not establish whether a Fonso ever lived here",
    )
}

fn ever_here(conn: &Connection, machine: Option<&str>) -> Result<bool, RegistryError> {
    let integrity: String = conn.query_row("PRAGMA quick_check(1)", [], |row| row.get(0))?;
    if integrity != "ok" {
        return Err(domain("storage_error", "the registry store is damaged"));
    }
    let origin: Option<String> = conn
        .query_row("SELECT machine_id FROM store_origin", [], |row| row.get(0))
        .optional()?;
    if machine
        .zip(origin.as_deref())
        .is_some_and(|(machine, origin)| machine != origin)
    {
        return Err(foreign());
    }
    if machine.is_none() && origin.is_some() {
        return Err(unknown());
    }
    let standalone: bool = conn.query_row(
        "SELECT state='disabled' FROM identity_log_state WHERE id=1",
        [],
        |row| row.get(0),
    )?;

    // The verified claim cache can name the holder or the computer that wrote
    // an archive; source checkpoints and receivers that took residence retain
    // history after that claim moves. Real local head bindings also prove a
    // home, but delegated work and staged, unclaimed receivers do not. Local
    // journal origin proves creation/import only on this side of an adoption;
    // after a replacement restore only locally sourced, live identities were
    // brought over. An ordinary edit can be made from elsewhere in the fleet.
    let local: bool = conn.query_row(
        "SELECT EXISTS(
           SELECT 1 FROM agent_move WHERE side='source' OR claim_landed_version IS NOT NULL
             OR step IN ('claimed','activating','activated','done')
           UNION ALL SELECT 1 FROM session_binding
             WHERE role='head' AND (held_on=?1 OR (held_on IS NULL AND registered_here=1 AND session_id IS NOT NULL))
           UNION ALL SELECT 1 FROM hub_kv_cache WHERE key GLOB 'residence.*'
             AND integrity_failed=0 AND accepted_revision=revision AND (
               json_extract(body,'$.holder')=?1 OR
               (json_extract(body,'$.holder.kind')='archive' AND json_extract(body,'$.writer')=?1))
           UNION ALL SELECT 1 FROM registry_journal
             WHERE origin='here' AND op IN ('agent.create','agent.import')
               AND seq > COALESCE((SELECT MAX(seq) FROM registry_journal WHERE op='store.adopt'
                 AND COALESCE(json_extract(payload_json,'$.restoreMode'),'') <> 'same_computer'),0)
         )",
        [machine],
        |row| row.get(0),
    )?;
    let mut agents = conn.prepare("SELECT agent_id,terminal_reason IS NULL FROM agent")?;
    let mut rows = agents.query([])?;
    let restored = restored_live_identity(conn)?;
    let first = rows.next()?;
    let incomplete_history = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM pending_reconcile
         UNION ALL SELECT 1 FROM hub_kv_cache c WHERE key GLOB 'residence.*'
           AND (body IS NOT NULL OR integrity_failed=1)
           AND NOT EXISTS(SELECT 1 FROM agent WHERE agent_id=substr(c.key,11))
         UNION ALL SELECT 1 FROM registry_journal j
           WHERE j.op IN ('agent.create','agent.import') AND j.origin='log'
             AND j.seq > COALESCE((SELECT MAX(seq) FROM registry_journal WHERE op='store.adopt'
               AND COALESCE(json_extract(payload_json,'$.restoreMode'),'') <> 'same_computer'),0)
             AND NOT EXISTS(SELECT 1 FROM agent WHERE agent_id=json_extract(j.payload_json,'$.entry.agent_id')))",
        [],
        |row| row.get::<_, bool>(0),
    )?;
    if first.is_none() && !local && !restored {
        return if incomplete_history {
            Err(unknown())
        } else {
            Ok(false)
        };
    }
    let machine = machine
        .filter(|id| origin.as_deref() == Some(*id))
        .ok_or_else(unknown)?;
    if local || restored {
        return Ok(true);
    }

    let mut row = first;
    let mut unproven = incomplete_history;
    while let Some(agent) = row {
        let id: String = agent.get(0)?;
        let live: bool = agent.get(1)?;
        if standalone && live {
            return Ok(true);
        }
        match cached_history(conn, &id, machine)? {
            History::Other => {}
            History::Unknown => unproven = true,
        }
        row = rows.next()?;
    }
    if unproven {
        Err(unknown())
    } else {
        Ok(false)
    }
}

fn restored_live_identity(conn: &Connection) -> rusqlite::Result<bool> {
    conn.query_row(
        "WITH restore AS (
           SELECT seq FROM registry_journal WHERE op='store.adopt'
             AND COALESCE(json_extract(payload_json,'$.restoreMode'),'') <> 'same_computer'
             ORDER BY seq DESC LIMIT 1
         ), local_creates AS (
           SELECT json_extract(j.payload_json,'$.entry.agent_id') AS id, restore.seq AS restored_at
             FROM registry_journal j, restore
             WHERE j.origin='here' AND j.op IN ('agent.create','agent.import') AND j.seq < restore.seq
               AND json_extract((SELECT payload_json FROM registry_journal WHERE seq=restore.seq),'$.restoreMode')='last_computer'
               AND j.seq > COALESCE((SELECT MAX(seq) FROM registry_journal WHERE op='store.adopt' AND seq < restore.seq
                 AND COALESCE(json_extract(payload_json,'$.restoreMode'),'') <> 'same_computer'),0)
         ) SELECT EXISTS(SELECT 1 FROM local_creates c WHERE (
           SELECT json_extract(j.payload_json,'$.entry.row.status') FROM registry_journal j
             WHERE j.seq<c.restored_at AND j.op GLOB 'agent.*' AND json_extract(j.payload_json,'$.entry.agent_id')=c.id
             ORDER BY j.seq DESC LIMIT 1
         )='live')",
        [],
        |row| row.get(0),
    )
}

enum History {
    Other,
    Unknown,
}

fn cached_history(conn: &Connection, id: &str, machine: &str) -> rusqlite::Result<History> {
    let Some(claim) = crate::hub_store::kv_cached(conn, &format!("residence.{id}"))? else {
        return Ok(History::Unknown);
    };
    if claim.integrity_failed || claim.accepted_revision != Some(claim.revision) {
        return Ok(History::Unknown);
    }
    let Some(body) = claim.body else {
        return Ok(History::Unknown);
    };
    let holder = body["holder"].as_str();
    // A latest foreign claim at a later generation does not reveal who held
    // earlier generations. Only an initial foreign claim and a received
    // identity establish a foreign-only history; otherwise do not guess.
    if holder.is_some_and(|id| id != machine && crate::member_box::valid_id(id))
        && body["gen"].as_u64() == Some(1)
        && body["cut_id"].is_null()
    {
        let received: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM registry_journal WHERE origin='log'
               AND op IN ('agent.create','agent.import') AND json_extract(payload_json,'$.entry.agent_id')=?1)",
            params![id],
            |row| row.get(0),
        )?;
        if received {
            return Ok(History::Other);
        }
    }
    Ok(History::Unknown)
}
