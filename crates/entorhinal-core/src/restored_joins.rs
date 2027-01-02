//! Restore-only join history, separate from the current computer's database.

use std::{
    fs,
    io::{self, Write},
    path::Path,
};

use serde::{Deserialize, Serialize};

use crate::{
    hub_join::{read_join_history, JoinHistoryEntry},
    open_immutable_store,
    store_restore::{create_private_file, sync_dir},
};

pub const FILE: &str = "restored-joins.json";
const VERSION: u32 = 1;
const MAX_COMPUTERS: usize = 8;

#[derive(Debug, Deserialize, Serialize)]
pub struct RestoredFrom {
    machine_id: String,
    joins: Vec<JoinHistoryEntry>,
}

#[derive(Deserialize, Serialize)]
struct Document {
    v: u32,
    restored_from: Vec<RestoredFrom>,
}

pub fn is_machine_id(id: &str) -> bool {
    id.len() == 32 && id.bytes().all(|byte| byte.is_ascii_hexdigit())
}

pub fn read(data: &Path) -> io::Result<Vec<RestoredFrom>> {
    read_bytes(&data.join(FILE))?
        .as_deref()
        .map_or_else(|| Ok(Vec::new()), decode)
}

pub fn decode(bytes: &[u8]) -> io::Result<Vec<RestoredFrom>> {
    let document: Document = serde_json::from_slice(bytes)?;
    if document.v != VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unsupported restored joins version",
        ));
    }
    let entries = document.restored_from;
    if entries.len() > MAX_COMPUTERS
        || entries.iter().enumerate().any(|(i, entry)| {
            !is_machine_id(&entry.machine_id)
                || entries[..i]
                    .iter()
                    .any(|other| other.machine_id.eq_ignore_ascii_case(&entry.machine_id))
        })
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid restored joins entries",
        ));
    }
    Ok(entries)
}

pub fn remember(entries: &mut Vec<RestoredFrom>, machine_id: &str, joins: Vec<JoinHistoryEntry>) {
    if !is_machine_id(machine_id) {
        return;
    }
    // Placement order, not the clocks on the backup computers, determines age.
    entries.retain(|entry| !entry.machine_id.eq_ignore_ascii_case(machine_id));
    entries.insert(
        0,
        RestoredFrom {
            machine_id: machine_id.into(),
            joins,
        },
    );
    entries.truncate(MAX_COMPUTERS);
}

pub fn read_backup(backup: &Path) -> rusqlite::Result<Vec<JoinHistoryEntry>> {
    let conn = open_immutable_store(backup)?;
    // A backup from before join history was introduced has no rows to carry.
    let has_history = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='hub_join_result')",
        [],
        |row| row.get::<_, bool>(0),
    )?;
    if has_history {
        read_join_history(&conn)
    } else {
        Ok(Vec::new())
    }
}

pub fn write(path: &Path, entries: Vec<RestoredFrom>) -> io::Result<()> {
    replace_bytes(
        path,
        &serde_json::to_vec(&Document {
            v: VERSION,
            restored_from: entries,
        })?,
    )
}

pub fn read_bytes(path: &Path) -> io::Result<Option<Vec<u8>>> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() => fs::read(path).map(Some),
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "not a regular file",
        )),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

pub fn replace_bytes(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut random = [0; 16];
    getrandom::getrandom(&mut random).map_err(|error| io::Error::other(error.to_string()))?;
    let temp = path.with_file_name(format!(
        ".restored-joins-{:032x}.tmp",
        u128::from_le_bytes(random)
    ));
    let mut file = create_private_file(&temp)?;
    let synced = file.write_all(bytes).and_then(|()| file.sync_all());
    drop(file);
    if let Err(error) = synced.and_then(|()| fs::rename(&temp, path)) {
        let _ = fs::remove_file(temp);
        return Err(error);
    }
    sync_dir(
        path.parent()
            .expect("file beside the database or in an undo folder"),
    )
}

/// Make the file what it was before a placement, which can be absent.
pub fn put_back(data: &Path, previous: Option<&[u8]>) -> io::Result<()> {
    match previous {
        Some(bytes) => replace_bytes(&data.join(FILE), bytes),
        None => remove(data),
    }
}

fn remove(data: &Path) -> io::Result<()> {
    match fs::remove_file(data.join(FILE)) {
        Ok(()) => sync_dir(data),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

pub(crate) fn clear_for_adoption(data: &Path) -> rusqlite::Result<()> {
    // These are also machine-local checkpoints. Refuse the reset if they
    // cannot be removed, rather than advertising another computer's history.
    remove(data).map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}
