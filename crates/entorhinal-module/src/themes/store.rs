use super::{error, wire, HandlerError};
use crate::{
    catalog_blob::{BlobStore, CHUNK_LIMIT},
    catalog_trust::{accept_theme_proof, ThemeProof},
};
use base64::{engine::general_purpose::STANDARD, Engine};
use entorhinal_catalog::{archive, semver::Version, status, theme};
use entorhinal_core::{
    catalog::CatalogRegistry, catalog_trust::CatalogStatus, theme_install, RegistryStore,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeSet;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Metadata {
    title: String,
    summary: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    forked_from: Option<wire::Fork>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pattern: Option<wire::Pattern>,
    modes: Vec<theme::Mode>,
    files: Vec<theme::File>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum State {
    Ok,
    Withdrawn,
    Removed,
}

impl State {
    fn text(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Withdrawn => "withdrawn",
            Self::Removed => "removed",
        }
    }
    fn from_status(state: status::State) -> Self {
        match state {
            status::State::Available => Self::Ok,
            status::State::Withdrawn => Self::Withdrawn,
            status::State::Revoked | status::State::Tombstoned => Self::Removed,
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct Installed {
    pub name: String,
    pub version: String,
    pub archive_sha256: String,
    publisher: wire::Publisher,
    #[serde(flatten)]
    metadata: Metadata,
    listed: Option<bool>,
    pub state: State,
    #[serde(skip_serializing_if = "Option::is_none")]
    update: Option<wire::VersionOnly>,
}

pub(super) struct Held {
    pub view: Installed,
    pub status: CatalogStatus,
    pub incarnation: String,
    at: i64,
}

impl From<rusqlite::Error> for HandlerError {
    fn from(e: rusqlite::Error) -> Self {
        if e.sqlite_error_code() == Some(rusqlite::ErrorCode::DiskFull) {
            return error(
                "theme_disk_full",
                "There is not enough space to save this theme.",
            );
        }
        tracing::warn!(error = %e, "theme store operation failed");
        error(
            "store_error",
            "The computer could not read or write its theme store.",
        )
    }
}

fn stored<T: serde::de::DeserializeOwned>(value: String) -> Result<T, HandlerError> {
    serde_json::from_str(&value)
        .map_err(|_| error("store_error", "A saved theme entry could not be read."))
}

pub(super) fn all(conn: &Connection, name: Option<&str>) -> Result<Vec<Held>, HandlerError> {
    let mut statement = conn.prepare(
        "SELECT i.name, i.version, archive_sha256, publisher, listed, metadata, s.proof, i.state,
                update_version, registry_incarnation, installed_at_ms, s.sequence, s.digest
         FROM theme_install i JOIN theme_status s USING (name,version)
         WHERE ?1 IS NULL OR i.name = ?1 ORDER BY i.name",
    )?;
    let mut rows = statement.query([name])?;
    let mut installed = Vec::new();
    while let Some(row) = rows.next()? {
        installed.push(Held {
            view: Installed {
                name: row.get(0)?,
                version: row.get(1)?,
                archive_sha256: row.get(2)?,
                publisher: stored(row.get(3)?)?,
                listed: row.get(4)?,
                metadata: stored(row.get(5)?)?,
                state: match row.get::<_, String>(7)?.as_str() {
                    "ok" => State::Ok,
                    "withdrawn" => State::Withdrawn,
                    "removed" => State::Removed,
                    _ => {
                        return Err(error(
                            "store_error",
                            "A saved theme has an unreadable state.",
                        ))
                    }
                },
                update: row
                    .get::<_, Option<String>>(8)?
                    .map(|version| wire::VersionOnly { version }),
            },
            status: held_status(row.get(6)?, row.get(11)?, row.get(12)?)?,
            incarnation: row.get(9)?,
            at: row.get(10)?,
        });
    }
    Ok(installed)
}

fn held_status(
    proof: String,
    sequence: i64,
    digest: String,
) -> Result<CatalogStatus, HandlerError> {
    let status: CatalogStatus = stored(proof)?;
    if Some(status.sequence) != u64::try_from(sequence).ok()
        || entorhinal_catalog::sha256_hex(status.canonical.as_bytes()) != digest
    {
        return Err(error(
            "store_error",
            "The computer could not verify a saved theme status.",
        ));
    }
    Ok(status)
}

pub(super) fn status_for(
    conn: &Connection,
    name: &str,
    version: &str,
) -> Result<Option<CatalogStatus>, HandlerError> {
    conn.query_row(
        "SELECT proof, sequence, digest FROM theme_status WHERE name=?1 AND version=?2",
        params![name, version],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )
    .optional()?
    .map(|(proof, sequence, digest)| held_status(proof, sequence, digest))
    .transpose()
}

fn hold(
    conn: &Connection,
    registry: &CatalogRegistry,
    candidate: &CatalogStatus,
    archive: &str,
) -> Result<status::State, HandlerError> {
    let current = theme_install::registry(conn)?.ok_or_else(super::unreachable)?;
    let prior = status_for(conn, &candidate.name, &candidate.version)?;
    let state = accept_theme_proof(&current, registry, prior.as_ref(), candidate, archive)
        .map_err(super::proof_error)?;
    let state_text = match state {
        status::State::Available => "available",
        status::State::Withdrawn => "withdrawn",
        status::State::Revoked => "revoked",
        status::State::Tombstoned => "tombstoned",
    };
    let sequence = i64::try_from(candidate.sequence).map_err(|_| super::broken())?;
    // Keep the hold even after removal or replacement. A stale registry reply
    // must not reopen an earlier signed version whose status moved forward.
    conn.execute("INSERT INTO theme_status (name,version,sequence,digest,state,proof)
                  VALUES (?1,?2,?3,?4,?5,?6) ON CONFLICT(name,version) DO UPDATE
                  SET sequence=excluded.sequence,digest=excluded.digest,state=excluded.state,proof=excluded.proof
                  WHERE excluded.sequence > theme_status.sequence",
        params![candidate.name, candidate.version, sequence,
            entorhinal_catalog::sha256_hex(candidate.canonical.as_bytes()), state_text, serialized(candidate)?])?;
    Ok(state)
}

pub(super) fn remember(
    store: &RegistryStore,
    registry: &CatalogRegistry,
    status: &CatalogStatus,
    archive: &str,
) -> Result<(), HandlerError> {
    let state = store.theme_transaction(|tx| hold(tx, registry, status, archive))?;
    allow_install(state)
}

fn allow_install(state: status::State) -> Result<(), HandlerError> {
    match state {
        status::State::Available => Ok(()),
        status::State::Withdrawn => Err(error(
            "version_withdrawn",
            "The publisher withdrew this version of the theme.",
        )),
        status::State::Revoked | status::State::Tombstoned => Err(super::removed()),
    }
}

fn one(conn: &Connection, name: &str) -> Result<Option<Held>, HandlerError> {
    Ok(all(conn, Some(name))?.pop())
}

pub(super) fn reusable(
    conn: &Connection,
    name: &str,
    version: &str,
) -> Result<Option<Installed>, HandlerError> {
    let Some(held) = one(conn, name)?.filter(|held| held.view.version == version) else {
        return Ok(None);
    };
    if held.view.state == State::Removed {
        return Err(super::removed());
    }
    Ok(Some(held.view))
}

pub(crate) fn marker(store: &RegistryStore) -> Result<String, HandlerError> {
    store.theme_metadata(|tx| {
        let rows: Vec<_> = all(tx, None)?.into_iter().map(|row| row.view).collect();
        let body = serde_json::to_vec(&rows)
            .map_err(|_| error("store_error", "The theme list could not be read."))?;
        Ok(entorhinal_catalog::sha256_hex(&body))
    })
}

pub(super) fn sweep(store: &RegistryStore) -> Result<(), HandlerError> {
    store.theme_transaction(|tx| {
        let root = store.store_folder().join("catalog/theme-blobs");
        if !root
            .try_exists()
            .map_err(crate::catalog_blob::CatalogError::from)?
        {
            return Ok(());
        }
        let keep = all(tx, None)?
            .into_iter()
            .filter(|row| row.view.state != State::Removed)
            .flat_map(|row| row.view.metadata.files.into_iter().map(|f| f.sha256))
            .collect::<BTreeSet<_>>();
        BlobStore::for_themes(store.store_folder())?.sweep_themes(&keep)?;
        Ok(())
    })
}

pub(super) fn cleanup(store: &RegistryStore) {
    if let Err(error) = sweep(store) {
        tracing::warn!(code = %error.code, "unused theme files could not be removed");
    }
}

pub(super) fn install(
    store: &RegistryStore,
    proof: ThemeProof,
    listed: Option<bool>,
    now: i64,
) -> Result<Installed, HandlerError> {
    let members = archive::read(&proof.archive).map_err(|_| super::broken())?;
    let checked = theme::check(&members).map_err(|problems| {
        let mut err = super::broken();
        err.detail = Some(json!({"problems": problems.into_iter().take(50).collect::<Vec<_>>()}));
        err
    })?;
    let manifest = proof.manifest;
    let mut files = checked.files;
    let pattern = files.iter().find_map(|file| match file.path.as_str() {
        "pattern.wasm" => Some(wire::Pattern::Wasm),
        "pattern.js" => Some(wire::Pattern::Js),
        _ => None,
    });
    for (mode, preview) in checked.previews {
        let path = match mode {
            theme::Mode::Light => "preview-light.png",
            theme::Mode::Dark => "preview-dark.png",
        };
        files.push(theme::File {
            path: path.into(),
            sha256: preview.sha256,
            bytes: preview.bytes,
        });
    }
    files.sort_unstable_by(|a, b| a.path.cmp(&b.path));
    let publisher = wire::Publisher {
        scope: wire::name(&manifest.name)?.scope,
        first_party: proof.first_party,
    };
    let row = Installed {
        name: manifest.name,
        version: manifest.version,
        archive_sha256: entorhinal_catalog::sha256_hex(&proof.archive),
        publisher,
        listed,
        metadata: Metadata {
            title: checked.title,
            summary: manifest.summary,
            forked_from: manifest
                .forked_from
                .map(|f| wire::Fork {
                    name: f.name,
                    version: f.version,
                })
                .filter(wire::Fork::valid),
            pattern,
            modes: checked.modes,
            files,
        },
        state: State::Ok,
        update: None,
    };
    let result = store.theme_transaction(|tx| {
        if let Some(already) = reusable(tx, &row.name, &row.version)? {
            return Ok(already);
        }
        allow_install(hold(
            tx,
            &proof.registry,
            &proof.status,
            &row.archive_sha256,
        )?)?;
        let blobs = BlobStore::for_themes(store.store_folder()).map_err(super::proof_error)?;
        for file in &row.metadata.files {
            blobs
                .publish_theme(members[&file.path])
                .map_err(super::proof_error)?;
        }
        tx.execute(
            "INSERT OR REPLACE INTO theme_install (name,version,archive_sha256,publisher,listed,
                 installed_at_ms,metadata,registry_url,registry_incarnation,state,update_version)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,'ok',NULL)",
            params![
                row.name,
                row.version,
                row.archive_sha256,
                serialized(&row.publisher)?,
                row.listed,
                now,
                serialized(&row.metadata)?,
                proof.registry.url,
                proof.registry.incarnation
            ],
        )?;
        Ok(row)
    });
    // On a failed transaction the old references are still authoritative.
    cleanup(store);
    result
}

fn serialized(value: &impl Serialize) -> Result<String, HandlerError> {
    serde_json::to_string(value).map_err(|_| {
        error(
            "store_error",
            "The computer could not save the theme entry.",
        )
    })
}

/// A read never waits for the writer, so a replacement or removal can delete the
/// file between choosing its row and opening it. Then the row says what happened.
pub(super) fn read(
    store: &RegistryStore,
    name: &str,
    path: &str,
    offset: u64,
    sha: Option<&str>,
) -> Result<Value, HandlerError> {
    let mut file = select(store, name, path, sha)?;
    loop {
        let result = chunk(store, &file, offset);
        if result.is_ok() {
            return result;
        }
        let now = select(store, name, path, sha)?;
        if now == file {
            return result;
        }
        file = now;
    }
}

fn select(
    store: &RegistryStore,
    name: &str,
    path: &str,
    sha: Option<&str>,
) -> Result<theme::File, HandlerError> {
    let theme = store
        .theme_metadata(|conn| one(conn, name))?
        .ok_or_else(super::not_installed)?;
    if theme.view.state == State::Removed {
        return Err(super::removed());
    }
    let file = theme
        .view
        .metadata
        .files
        .into_iter()
        .find(|f| f.path == path)
        .ok_or_else(|| error("not_found", "The installed theme does not have that file."))?;
    if sha.is_some_and(|sha| sha != file.sha256) {
        return Err(error(
            "theme_changed",
            "The theme changed. Read its new file list and try again.",
        ));
    }
    Ok(file)
}

fn chunk(store: &RegistryStore, file: &theme::File, offset: u64) -> Result<Value, HandlerError> {
    let start = usize::try_from(offset)
        .ok()
        .filter(|start| *start <= file.bytes)
        .ok_or_else(|| {
            error(
                "invalid_params",
                "The offset is past the end of the theme file.",
            )
        })?;
    let bytes = BlobStore::for_themes(store.store_folder())?
        .read_verified(&file.sha256)
        .map_err(super::proof_error)?;
    if bytes.len() != file.bytes {
        return Err(super::broken());
    }
    let end = (start + CHUNK_LIMIT as usize).min(bytes.len());
    Ok(
        json!({"sha256": file.sha256, "offset": offset, "bytes": end - start,
            "total": bytes.len(), "data": STANDARD.encode(&bytes[start..end])}),
    )
}

pub(super) fn remove(store: &RegistryStore, name: &str) -> Result<bool, HandlerError> {
    let removed = store.theme_transaction::<_, HandlerError>(|tx| {
        Ok(tx.execute("DELETE FROM theme_install WHERE name = ?1", [name])? != 0)
    })?;
    cleanup(store);
    Ok(removed)
}

pub(super) fn observe(
    store: &RegistryStore,
    prior: &Held,
    expected: &CatalogRegistry,
    status: Option<&CatalogStatus>,
    listing: Option<Option<&str>>,
) -> Result<bool, HandlerError> {
    let result = store.theme_transaction(|tx| {
        let Some(current) = one(tx, &prior.view.name)? else { return Ok(false); };
        if current.at != prior.at || current.view.version != prior.view.version
            || current.view.archive_sha256 != prior.view.archive_sha256 || current.incarnation != prior.incarnation
            || current.status.canonical != prior.status.canonical || current.view.state == State::Removed
        {
            return Ok(false);
        }
        let registry = theme_install::registry(tx)?.ok_or_else(super::unreachable)?;
        if registry.url != expected.url || registry.incarnation != expected.incarnation || registry.roots != expected.roots {
            return Ok(false);
        }
        let mut state = current.view.state;
        if let Some(next) = status {
            let verified = hold(tx, expected, next, &current.view.archive_sha256)?;
            state = State::from_status(verified);
        }
        let mut listed = current.view.listed;
        let mut update = current.view.update.as_ref().map(|v| v.version.as_str());
        if state == State::Removed {
            update = None;
        } else if let Some(listing) = listing {
            listed = Some(listing == Some(current.view.version.as_str()));
            update = listing.filter(|v| v.parse::<Version>().ok() > current.view.version.parse::<Version>().ok());
        }
        let changed = state != current.view.state || listed != current.view.listed
            || update != current.view.update.as_ref().map(|v| v.version.as_str());
        tx.execute("UPDATE theme_install SET state=?2,listed=?3,update_version=?4
                    WHERE name=?1 AND (state IS NOT ?2 OR listed IS NOT ?3 OR update_version IS NOT ?4)",
            params![current.view.name, state.text(), listed, update])?;
        Ok(changed)
    });
    if result.as_ref().is_ok_and(|changed| *changed) {
        cleanup(store);
    }
    result
}
