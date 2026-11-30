//! Read-only lookup for the catalog's machine-local content-addressed store.
use entorhinal_catalog::{is_hex, sha256_hex};
use std::io::Read;
use std::path::Path;

#[derive(Debug)]
pub struct BlobReadError {
    pub code: &'static str,
    pub message: String,
}

impl BlobReadError {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

impl From<std::io::Error> for BlobReadError {
    fn from(error: std::io::Error) -> Self {
        if error.kind() == std::io::ErrorKind::NotFound {
            Self::new("blob_unknown", "unknown digest")
        } else {
            Self::new("blob_io", error.to_string())
        }
    }
}

pub fn read_verified(store_folder: &Path, digest: &str) -> Result<Vec<u8>, BlobReadError> {
    read_verified_from_root(&blob_root(store_folder), digest)
}

pub fn blob_root(store_folder: &Path) -> std::path::PathBuf {
    store_folder.join("catalog").join("blobs")
}

pub fn read_verified_from_root(root: &Path, digest: &str) -> Result<Vec<u8>, BlobReadError> {
    if !is_hex(digest, 64) {
        return Err(BlobReadError::new(
            "blob_request_invalid",
            "sha256 must be 64 lower-case hex digits",
        ));
    }
    let path = root.join(digest);
    if !std::fs::symlink_metadata(&path)?.file_type().is_file() {
        return Err(BlobReadError::new("blob_io", "blob is not a regular file"));
    }
    let file = std::fs::File::open(path)?;
    let mut bytes = Vec::new();
    file.take(10_485_761)
        .read_to_end(&mut bytes)
        .map_err(|e| BlobReadError::new("blob_io", e.to_string()))?;
    if bytes.len() > 10_485_760 {
        return Err(BlobReadError::new(
            "blob_corrupt",
            "blob exceeds the archive cap",
        ));
    }
    if sha256_hex(&bytes) != digest {
        return Err(BlobReadError::new(
            "blob_corrupt",
            format!("corrupted blob {digest}"),
        ));
    }
    Ok(bytes)
}
