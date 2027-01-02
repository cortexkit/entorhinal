use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde_json::Value;

use crate::{enable_state::HubClaim, shared_entry::decode_error, RegistryError, RegistryStore};

pub(crate) const V91_FIRST_LIST_PLACE: &str = "
CREATE TABLE first_list_place (
    agent_id TEXT PRIMARY KEY NOT NULL,
    holder TEXT,
    gen INTEGER NOT NULL,
    archive_body TEXT
);";

/// Save the old places before the records and the evidence behind them are
/// cleared. A NULL computer means the computer adopting the copy, which may
/// have a different identity from the computer that backed it up.
pub(crate) fn capture(tx: &Transaction<'_>, source: &str) -> rusqlite::Result<()> {
    let through = tx.query_row(
        "SELECT last_applied_position FROM identity_log_state WHERE id=1",
        [],
        |r| r.get(0),
    )?;
    let mut agents = tx.prepare("SELECT agent_id FROM agent WHERE terminal_reason IS NULL")?;
    let mut insert = tx.prepare(
        "INSERT INTO first_list_place(agent_id,holder,gen,archive_body) VALUES(?1,?2,?3,?4)
         ON CONFLICT(agent_id) DO UPDATE SET holder=excluded.holder,gen=excluded.gen,
           archive_body=excluded.archive_body",
    )?;
    for id in agents.query_map([], |r| r.get::<_, String>(0))? {
        let id = id?;
        // A refused newer revision does not erase the last accepted body.
        let body =
            crate::hub_store::kv_cached(tx, &format!("residence.{id}"))?.and_then(|row| row.body);
        if let Some(body) = &body {
            let gen = body["gen"].as_i64().unwrap_or_default().max(1);
            if body["holder"]["kind"] == "archive" {
                insert.execute(params![id, None::<&str>, gen, body.to_string()])?;
                continue;
            }
            if let Some(holder) = body["holder"].as_str() {
                insert.execute(params![
                    id,
                    other_computer(holder, source),
                    gen,
                    None::<&str>
                ])?;
                continue;
            }
        }
        if let Some(holder) =
            crate::hub_join::data::placement::evidence_computer(tx, &id, through, source)?
        {
            insert.execute(params![
                id,
                other_computer(&holder, source),
                1,
                None::<&str>
            ])?;
        }
    }
    Ok(())
}

fn other_computer<'a>(holder: &'a str, source: &str) -> Option<&'a str> {
    (holder != source
        && (crate::member_box::valid_id(holder)
            || holder
                .strip_prefix("engram:")
                .is_some_and(crate::member_box::valid_id)))
    .then_some(holder)
}

pub(crate) fn other_computers(conn: &Connection) -> rusqlite::Result<Vec<String>> {
    let mut statement = conn.prepare(
        "SELECT DISTINCT holder FROM first_list_place WHERE holder IS NOT NULL ORDER BY holder",
    )?;
    let rows = statement.query_map([], |row| row.get(0))?;
    rows.collect()
}

pub(crate) fn claim(
    conn: &Connection,
    agent_id: String,
    own_box: &str,
) -> rusqlite::Result<HubClaim> {
    let (holder, generation, archived) = conn
        .query_row(
            "SELECT holder,gen,archive_body IS NOT NULL FROM first_list_place WHERE agent_id=?1",
            [&agent_id],
            |r| {
                Ok((
                    r.get::<_, Option<String>>(0)?,
                    r.get(1)?,
                    r.get::<_, bool>(2)?,
                ))
            },
        )
        .optional()?
        .unwrap_or((None, 1, false));
    Ok(HubClaim {
        agent_id,
        holder: (!archived).then(|| holder.unwrap_or_else(|| own_box.into())),
        generation: if archived { 0 } else { generation },
    })
}

impl RegistryStore {
    pub fn first_list_archives(&self) -> Result<Vec<(String, Value)>, RegistryError> {
        self.read(|conn| {
            let mut statement = conn.prepare(
                "SELECT agent_id,archive_body FROM first_list_place
                  WHERE archive_body IS NOT NULL ORDER BY agent_id",
            )?;
            let rows = statement.query_map([], |row| {
                let body = serde_json::from_str(&row.get::<_, String>(1)?).map_err(decode_error)?;
                Ok((row.get(0)?, body))
            })?;
            rows.collect()
        })
    }

    pub fn finish_first_list_places(&self) -> Result<(), RegistryError> {
        self.with_where_changes(|tx| {
            tx.execute("DELETE FROM first_list_place", [])?;
            Ok(())
        })
        .map_err(RegistryError::Store)
    }
}
