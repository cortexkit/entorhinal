use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, OpenOptions},
    io::{self, BufReader, Write},
    path::Path,
};

use serde::{Deserialize, Serialize};

const STATE: &str = "restore-takeover.json";

#[derive(Debug, Deserialize, Serialize)]
pub(super) struct Work {
    pub run: String,
    pub lost: String,
    pub fleet: String,
    pub confirmed: BTreeSet<String>,
    pub projected: Vec<String>,
    /// Fonsos that lived on the lost computer when the backup was made. `None`
    /// in a file that an earlier version wrote.
    #[serde(default)]
    pub lived_there: Option<BTreeSet<String>>,
    // None means no folder to-do remains. Some(empty) means the to-do can be
    // marked done, but the service has not acknowledged it yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_folders: Option<BTreeSet<String>>,
    pub retire_names: BTreeMap<String, BTreeSet<String>>,
    pub plan_digest: String,
    pub document_digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub join_undo: Option<super::join_undo::JoinUndo>,
    pub stage: Stage,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub(super) enum Stage {
    // The intent can be saved before the service-visible marker is published.
    Prepared,
    // A restart may continue without the marker only after authorized deferral.
    Authorized { deferred: bool },
    // The service to-do is retried separately from the completed takeover.
    Complete { took: bool, marked: bool },
    // A whole-store replacement has no takeover to authorize or record.
    FoldersOnly,
    Refused,
    Cancelled { took: bool },
}

impl Work {
    pub fn folders_only(
        run: &str,
        document_digest: &str,
        agents: BTreeSet<String>,
        projects: BTreeSet<String>,
    ) -> Self {
        Self {
            run: run.into(),
            lost: String::new(),
            fleet: String::new(),
            confirmed: BTreeSet::new(),
            projected: Vec::new(),
            lived_there: Some(agents),
            project_folders: Some(projects),
            retire_names: BTreeMap::new(),
            plan_digest: String::new(),
            document_digest: document_digest.into(),
            join_undo: None,
            stage: Stage::FoldersOnly,
        }
    }

    pub fn read(data: &Path) -> io::Result<Option<Self>> {
        let path = data.join(STATE);
        match fs::symlink_metadata(&path) {
            Ok(meta) if !meta.is_file() || meta.len() > 2 * 1024 * 1024 => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid restore work file",
                ));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
            Ok(_) => (),
        }
        serde_json::from_reader(BufReader::new(File::open(path)?))
            .map(Some)
            .map_err(Into::into)
    }

    pub fn write(&self, data: &Path) -> io::Result<()> {
        atomic_json(&data.join(STATE), self)
    }

    pub fn remove(data: &Path) -> io::Result<()> {
        remove(data, STATE)
    }
}

pub(super) fn atomic_json(path: &Path, document: &impl Serialize) -> io::Result<()> {
    let bytes = serde_json::to_vec(document)?;
    let mut random = [0; 16];
    getrandom::getrandom(&mut random).map_err(|error| io::Error::other(error.to_string()))?;
    let temporary = path.with_file_name(format!(".restore-{:032x}", u128::from_le_bytes(random)));
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(&temporary)?;
    let synced = file.write_all(&bytes).and_then(|()| file.sync_all());
    drop(file);
    let published =
        synced.and_then(|()| subc_os::durable_replace(&temporary, path).map_err(Into::into));
    if published.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    published
}

pub(super) fn remove(data: &Path, file: &str) -> io::Result<()> {
    match fs::remove_file(data.join(file)) {
        Ok(()) => sync_folder(data),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

/// The shared helper refuses a path with a link anywhere in it. A home folder
/// may well be reached through one, so give it the resolved path; otherwise a
/// finished restore would fail on its last step there.
pub(super) fn sync_folder(data: &Path) -> io::Result<()> {
    #[cfg(unix)]
    let data = &fs::canonicalize(data)?;
    subc_os::sync_directory(data)
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn restore_first_start_removes_its_files_below_a_linked_home() {
        let scratch = cortexkit_test_support::ScratchDir::new("restore-linked-home");
        let real = scratch.path().join("real");
        let linked = scratch.path().join("linked");
        fs::create_dir(&real).unwrap();
        std::os::unix::fs::symlink(&real, &linked).unwrap();
        fs::write(linked.join("restored.json"), "{}").unwrap();
        remove(&linked, "restored.json").unwrap();
        assert!(!real.join("restored.json").exists());
        remove(&linked, "restored.json").unwrap();
    }
}
