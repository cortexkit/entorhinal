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
    pub retire_names: BTreeMap<String, BTreeSet<String>>,
    pub plan_digest: String,
    pub document_digest: String,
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
    Refused,
    Cancelled { took: bool },
}

impl Work {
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
        Ok(()) => subc_os::sync_directory(data),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}
