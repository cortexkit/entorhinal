use std::{
    io,
    path::{Path, PathBuf},
};

use entorhinal_core::restored_joins;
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
        match self.previous() {
            Ok(previous) => restored_joins::put_back(data, previous.as_deref()),
            // The service removes a run's undo folder when it is done with the
            // run. Then the list stays as it is, because failing here would
            // stop every later restore on this computer.
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                tracing::warn!(
                    "the earlier list of restored joins is gone, so the current one stays"
                );
                Ok(())
            }
            Err(error) => Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn restore_join_undo_keeps_the_list_when_its_snapshot_is_gone() {
        let scratch = cortexkit_test_support::ScratchDir::new("join-undo-gone");
        let (data, undo) = (scratch.path().join("data"), scratch.path().join("undo"));
        fs::create_dir(&data).unwrap();
        fs::create_dir(&undo).unwrap();
        let live = data.join(restored_joins::FILE);
        let snapshot = JoinUndo::save(undo.clone(), Some(b"before")).unwrap();
        fs::write(&live, b"after").unwrap();

        snapshot.restore(&data).unwrap();
        assert_eq!(fs::read(&live).unwrap(), b"before");

        fs::write(&live, b"after").unwrap();
        fs::remove_dir_all(undo).unwrap();
        snapshot.restore(&data).unwrap();
        assert_eq!(fs::read(&live).unwrap(), b"after");
    }
}
