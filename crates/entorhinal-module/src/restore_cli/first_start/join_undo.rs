use std::{
    io,
    path::{Path, PathBuf},
};

use entorhinal_core::restored_joins::{self, FILE};
use serde::{Deserialize, Serialize};

const SNAPSHOT: &str = "restore-takeover-joins.previous";

#[derive(Debug, Deserialize, Serialize)]
pub(super) struct JoinUndo {
    folder: PathBuf,
    had_previous: bool,
}

impl JoinUndo {
    pub(super) fn save(folder: PathBuf, previous: Option<&[u8]>) -> io::Result<Self> {
        // Keep the bytes, not a decoded document: undo must even restore a
        // file from a newer version we don't understand.
        if let Some(bytes) = previous {
            restored_joins::replace_bytes(&folder.join(SNAPSHOT), bytes)?;
        }
        Ok(Self {
            folder,
            had_previous: previous.is_some(),
        })
    }

    pub(super) fn previous(&self) -> io::Result<Option<Vec<u8>>> {
        if !self.had_previous {
            return Ok(None);
        }
        restored_joins::read_bytes(&self.folder.join(SNAPSHOT))?
            .map(Some)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    "the restored joins undo snapshot is missing",
                )
            })
    }

    pub(super) fn restore(&self, data: &Path) -> io::Result<()> {
        match self.previous()? {
            Some(bytes) => restored_joins::replace_bytes(&data.join(FILE), &bytes),
            None => restored_joins::remove(data),
        }
    }
}
