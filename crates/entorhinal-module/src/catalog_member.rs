//! Verified member reads from content-addressed catalog archives.
use super::{
    catalog_blob::{BlobRange, BlobStore, CatalogError, CHUNK_LIMIT},
    catalog_ops::{refuse_tombstoned_blob, READ_BOUND},
    encode_result, invalid_params, HandlerError, ProjectsHandler, RouteKey,
};
use entorhinal_catalog::{archive, record, sha256_hex};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::time::Instant;

pub(super) const READ_MEMBER: &str = "catalog.read_member";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadMember {
    archive_sha256: String,
    path: String,
    offset: Option<u64>,
    length: Option<u64>,
}

impl ProjectsHandler {
    pub(super) async fn catalog_read_member(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let deadline = received + READ_BOUND;
        self.admit_catalog_consumer(READ_MEMBER, key, deadline)
            .await?;
        let p: ReadMember = serde_json::from_value(params).map_err(invalid_params)?;
        let store = self.with_store(|s| Ok(s.clone()))?;
        crate::catalog_sql::until(deadline, READ_MEMBER, move || {
            refuse_tombstoned_blob(&store, &p.archive_sha256)?;
            let range = BlobRange::new(
                p.offset.unwrap_or_default(),
                p.length.unwrap_or(CHUNK_LIMIT),
            )?;
            let blobs = BlobStore::new(store.store_folder())?;
            let archive = blobs.read_verified(&p.archive_sha256).map_err(|error| {
                if error.code == "blob_unknown" {
                    CatalogError::new("blob_not_found", error.message)
                } else {
                    error
                }
            })?;
            let bytes = verified_member(&archive, &p.path)?;
            if p.path == "ck.json"
                && store.catalog_manifest_mismatch(&p.archive_sha256, &sha256_hex(bytes))?
            {
                return Err(CatalogError::new(
                    "blob_corrupt",
                    "archive manifest does not match the recorded digest",
                )
                .into());
            }
            encode_result(range.encode(bytes)?)
        })
        .await
    }
}

fn verified_member<'a>(archive: &'a [u8], path: &str) -> Result<&'a [u8], HandlerError> {
    let members = archive::read(archive)
        .map_err(|_| CatalogError::new("blob_corrupt", "stored package archive is invalid"))?;
    // Package verification authenticates the embedded manifest before storing
    // the archive. Its digest binds those same bytes during consumer checks,
    // even before the plan records which packages it will install.
    let (manifest_bytes, manifest) = members
        .get("ck.json")
        .and_then(|&bytes| {
            record::parse_manifest(bytes)
                .ok()
                .map(|manifest| (bytes, manifest))
        })
        .ok_or_else(|| CatalogError::new("blob_corrupt", "stored package manifest is invalid"))?;
    if path == "ck.json" {
        return Ok(manifest_bytes);
    }
    let entry = manifest
        .files
        .iter()
        .find(|f| f.path == path)
        .ok_or_else(|| HandlerError {
            code: "member_not_found".into(),
            message: "path is not listed in the package inventory".into(),
            detail: Some(json!({"field": "path"})),
        })?;
    let bytes = members.get(path).copied().ok_or_else(|| {
        CatalogError::new(
            "blob_corrupt",
            "inventory member is missing from the archive",
        )
    })?;
    if bytes.len() as u64 != entry.bytes || sha256_hex(bytes) != entry.sha256 {
        return Err(CatalogError::new(
            "blob_corrupt",
            "archive member does not match the inventory",
        )
        .into());
    }
    Ok(bytes)
}
