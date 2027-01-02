//! Machine-local content-addressed package bytes; SQLite stores only catalog metadata.
use base64::Engine;
use entorhinal_catalog::{is_hex, sha256_hex};
use std::borrow::Cow;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

pub const CHUNK_LIMIT: u64 = 1_048_576;

#[derive(Clone, Debug)]
pub struct CatalogError {
    pub code: Cow<'static, str>,
    pub message: String,
    pub detail: Option<serde_json::Value>,
}
impl CatalogError {
    pub fn new(code: impl Into<Cow<'static, str>>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            detail: None,
        }
    }
}
impl std::fmt::Display for CatalogError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}
impl std::error::Error for CatalogError {}
impl From<std::io::Error> for CatalogError {
    fn from(error: std::io::Error) -> Self {
        let detail = (error.kind() == std::io::ErrorKind::StorageFull)
            .then(|| serde_json::json!({"disk_full": true}));
        Self {
            code: "blob_io".into(),
            message: error.to_string(),
            detail,
        }
    }
}

pub(super) struct BlobRange {
    offset: u64,
    length: u64,
}
impl BlobRange {
    pub(super) fn new(offset: u64, length: u64) -> Result<Self, CatalogError> {
        if length == 0 || length > CHUNK_LIMIT || offset.checked_add(length).is_none() {
            return Err(CatalogError::new(
                "blob_request_invalid",
                "length must be 1..=1 MiB and the range must not overflow",
            ));
        }
        Ok(Self { offset, length })
    }

    pub(super) fn encode(self, bytes: &[u8]) -> Result<serde_json::Value, CatalogError> {
        let start = usize::try_from(self.offset)
            .ok()
            .filter(|s| *s <= bytes.len())
            .ok_or_else(|| {
                CatalogError::new("blob_request_invalid", "offset exceeds blob length")
            })?;
        let end = start.saturating_add(self.length as usize).min(bytes.len());
        Ok(
            serde_json::json!({"bytes": base64::engine::general_purpose::STANDARD.encode(&bytes[start..end]), "offset": self.offset, "total": bytes.len()}),
        )
    }
}

#[derive(Clone)]
pub struct BlobStore {
    root: PathBuf,
}
impl BlobStore {
    pub fn new(store_folder: &Path) -> Result<Self, CatalogError> {
        Self::open(entorhinal_core::catalog_blob::blob_root(store_folder))
    }
    pub(crate) fn for_themes(store_folder: &Path) -> Result<Self, CatalogError> {
        Self::open(store_folder.join("catalog").join("theme-blobs")).map_err(theme_disk_error)
    }
    fn open(root: PathBuf) -> Result<Self, CatalogError> {
        for path in [root.parent().expect("blob store has a parent"), &root] {
            fs::create_dir_all(path)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
            }
        }
        Ok(Self { root })
    }
    fn path(&self, digest: &str) -> Result<PathBuf, CatalogError> {
        if !is_hex(digest, 64) {
            return Err(CatalogError::new(
                "blob_request_invalid",
                "sha256 must be 64 lower-case hex digits",
            ));
        }
        Ok(self.root.join(digest))
    }
    // Package-signature and archive validation belong to the caller; this method
    // only atomically publishes bytes under their computed content address.
    #[allow(dead_code)]
    pub fn publish(&self, bytes: &[u8]) -> Result<String, CatalogError> {
        self.publish_before_rename(bytes, || Ok(()))
    }
    pub(crate) fn publish_theme(&self, bytes: &[u8]) -> Result<String, CatalogError> {
        self.publish_before_rename(bytes, || Ok(()))
            .map_err(theme_disk_error)
    }
    pub(crate) fn sweep_themes(
        &self,
        keep: &std::collections::BTreeSet<String>,
    ) -> Result<(), CatalogError> {
        for item in fs::read_dir(&self.root)? {
            let item = item?;
            let name = item.file_name();
            if name.to_str().is_some_and(|name| {
                (is_hex(name, 64) && !keep.contains(name))
                    || name
                        .strip_prefix('.')
                        .and_then(|n| n.strip_suffix(".tmp"))
                        .is_some_and(|n| is_hex(n, 32))
            }) {
                fs::remove_file(item.path())?;
            }
        }
        Ok(())
    }
    fn publish_before_rename(
        &self,
        bytes: &[u8],
        before_rename: impl FnOnce() -> Result<(), CatalogError>,
    ) -> Result<String, CatalogError> {
        let digest = sha256_hex(bytes);
        let destination = self.path(&digest)?;
        if destination.exists() {
            self.read_verified(&digest)?;
            return Ok(digest);
        }
        let mut random = [0u8; 16];
        getrandom::getrandom(&mut random)
            .map_err(|e| CatalogError::new("blob_io", e.to_string()))?;
        let temporary = self
            .root
            .join(format!(".{}.tmp", entorhinal_catalog::hex(&random)));
        let result = (|| {
            let mut options = OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            let mut file = options.open(&temporary)?;
            file.write_all(bytes)?;
            file.sync_all()?;
            before_rename()?;
            fs::rename(&temporary, &destination)?;
            #[cfg(unix)]
            fs::File::open(&self.root)?.sync_all()?;
            Ok::<_, CatalogError>(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(&temporary);
        }
        result?;
        Ok(digest)
    }
    pub fn read_verified(&self, digest: &str) -> Result<Vec<u8>, CatalogError> {
        entorhinal_core::catalog_blob::read_verified_from_root(&self.root, digest)
            .map_err(|error| CatalogError::new(error.code, error.message))
    }
    pub fn read_chunk(
        &self,
        digest: &str,
        offset: u64,
        length: u64,
    ) -> Result<serde_json::Value, CatalogError> {
        let range = BlobRange::new(offset, length)?;
        range.encode(&self.read_verified(digest)?)
    }
}

fn theme_disk_error(error: CatalogError) -> CatalogError {
    if error
        .detail
        .as_ref()
        .is_some_and(|d| d["disk_full"] == true)
    {
        CatalogError::new(
            "theme_disk_full",
            "There is not enough space to save this theme.",
        )
    } else {
        error
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn blob_roundtrip_and_chunks() {
        let (dir, _) = crate::tests::scratch_descriptor("catalog-blob");
        let store = BlobStore::new(&dir).unwrap();
        let bytes = vec![42; CHUNK_LIMIT as usize + 3];
        let digest = store.publish(&bytes).unwrap();
        assert_eq!(store.read_verified(&digest).unwrap(), bytes);
        assert_eq!(
            store.read_chunk(&digest, CHUNK_LIMIT, 10).unwrap()["bytes"],
            "Kioq"
        );
        assert!(store.read_chunk(&digest, 0, CHUNK_LIMIT + 1).is_err());
        assert!(store.read_chunk(&digest, u64::MAX, 1).is_err());
        assert_eq!(
            store.read_chunk("../store.db", 0, 1).unwrap_err().code,
            "blob_request_invalid"
        );
        assert!(store.read_chunk(&digest, 0, 0).is_err());
        assert!(store.read_chunk(&digest, u64::MAX, CHUNK_LIMIT).is_err());
        assert_eq!(
            store.read_chunk(&digest, bytes.len() as u64, 1).unwrap()["bytes"],
            ""
        );
        assert_eq!(store.publish(&bytes).unwrap(), digest);
        assert_eq!(
            BlobStore::new(&dir)
                .unwrap()
                .read_verified(&digest)
                .unwrap(),
            bytes
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&store.root).unwrap().permissions().mode() & 0o777,
                0o700
            );
            assert_eq!(
                fs::metadata(dir.join("catalog"))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o700
            );
        }
        fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn failed_blob_publication_leaves_no_digest_or_partial_file() {
        let (dir, _) = crate::tests::scratch_descriptor("catalog-atomic");
        let store = BlobStore::new(&dir).unwrap();
        assert!(store
            .publish_before_rename(b"unfinished", || Err(CatalogError::new(
                "blob_io",
                "injected pre-rename failure"
            )))
            .is_err());
        assert!(fs::read_dir(&store.root).unwrap().next().is_none());
        assert_eq!(
            store
                .read_chunk(&sha256_hex(b"unfinished"), 0, 1)
                .unwrap_err()
                .code,
            "blob_unknown"
        );
        let digest = store.publish(b"finished").unwrap();
        assert_eq!(
            BlobStore::new(&dir)
                .unwrap()
                .read_verified(&digest)
                .unwrap(),
            b"finished"
        );
        fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn oversized_stored_file_is_bounded_and_refused() {
        let (dir, _) = crate::tests::scratch_descriptor("catalog-large-store");
        let store = BlobStore::new(&dir).unwrap();
        let bytes = vec![0; 10_485_761];
        let digest = sha256_hex(&bytes);
        fs::write(store.path(&digest).unwrap(), bytes).unwrap();
        assert_eq!(
            store.read_verified(&digest).unwrap_err().code,
            "blob_corrupt"
        );
        fs::remove_dir_all(dir).unwrap();
    }
    #[cfg(unix)]
    #[test]
    fn symlink_blob_is_not_a_verified_regular_file() {
        let (dir, _) = crate::tests::scratch_descriptor("catalog-link");
        let store = BlobStore::new(&dir).unwrap();
        let digest = sha256_hex(b"target");
        fs::write(dir.join("outside"), b"target").unwrap();
        std::os::unix::fs::symlink(dir.join("outside"), store.path(&digest).unwrap()).unwrap();
        assert_eq!(store.read_verified(&digest).unwrap_err().code, "blob_io");
        fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn corrupted_blob_is_refused() {
        let (dir, _) = crate::tests::scratch_descriptor("catalog-corrupt");
        let store = BlobStore::new(&dir).unwrap();
        let digest = store.publish(b"original").unwrap();
        fs::write(store.path(&digest).unwrap(), b"corrupted").unwrap();
        assert_eq!(
            store.read_chunk(&digest, 0, 1).unwrap_err().code,
            "blob_corrupt"
        );
        assert_eq!(store.publish(b"original").unwrap_err().code, "blob_corrupt");
        fs::remove_dir_all(dir).unwrap();
    }
}
