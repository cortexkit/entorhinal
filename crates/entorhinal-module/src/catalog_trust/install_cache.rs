use super::*;
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use tokio::time::Instant;

pub(crate) type InstallRecords = Arc<Mutex<VerifiedRecords>>;

struct SignedPackage {
    canonical_record: Box<[u8]>,
    signature: String,
    manifest_sha256: String,
    archive_sha256: String,
}

impl SignedPackage {
    fn canonical(&self) -> &str {
        std::str::from_utf8(&self.canonical_record).expect("canonical record came from a String")
    }

    fn record(&self) -> Result<record::Record, Refusal> {
        serde_json::from_slice(&self.canonical_record)
            .map_err(|_| Refusal::field(RefusalCode::RecordInvalid, "json"))
    }

    fn package(
        &self,
        record: record::Record,
        manifest_bytes: &[u8],
        archive_bytes: &[u8],
    ) -> Result<record::VerifiedPackage, Refusal> {
        // Only fully verified packages enter the cache. Reading both blobs by
        // their checked digests gives us those same bytes, so cross-file and
        // per-file checks still hold. Decode the values needed by the caller.
        let manifest = record::parse_manifest(manifest_bytes)?;
        let bundled_skills = record::extract_verified_bundled_skills(&manifest, archive_bytes)?;
        Ok(record::VerifiedPackage {
            record,
            manifest,
            canonical_record: self.canonical().to_owned(),
            bundled_skills,
        })
    }
}

struct Entry {
    registry: String,
    incarnation: String,
    scope: String,
    name: String,
    version: String,
    record_digest: String,
    signed: Arc<SignedPackage>,
}

// Keep at most 256 proofs of verification, with canonical records no larger
// than 64 KiB. Manifest and archive bytes stay in the blob store.
#[derive(Default)]
pub(crate) struct VerifiedRecords(VecDeque<Entry>);

impl Entry {
    fn matches(&self, trust: &CatalogTrust, name: &str, version: &str) -> bool {
        self.registry == trust.registry.url
            && self.incarnation == trust.registry.incarnation
            && self.scope == trust.scope
            && self.name == name
            && self.version == version
    }
}

type VerificationKeys = Result<Arc<[statements::ScopeKey]>, NetworkError>;

// Filled by one request, whose result every trust value holding it uses.
pub(super) type SharedScopeKeys = Arc<tokio::sync::OnceCell<VerificationKeys>>;

/// The longest time one pass relies on the registry and publisher keys it read.
/// Scope key lists carry publisher revocations, so a pass that takes longer
/// reads them again.
const PASS_KEYS_MAX_AGE: Duration = Duration::from_secs(60);

/// What one install, review or default-install pass has read from its
/// registries. A pass refreshes a scope each time it resolves packages, often
/// once per package. The later refreshes still ask for new statuses, but reuse
/// the registry and publisher keys while the status feed hasn't moved. Never
/// share a value between passes, or across a wait for a person's answer.
#[derive(Clone, Default)]
pub(crate) struct RegistryPass(Arc<Mutex<BTreeMap<String, ScopeSlot>>>);

type ScopeSlot = Arc<tokio::sync::Mutex<Option<ScopeRead>>>;

struct ScopeRead {
    registry: CatalogRegistry,
    read_only: bool,
    feed_position: Option<u64>,
    scope_keys: SharedScopeKeys,
    at: Instant,
}

impl ScopeRead {
    fn usable(&self, trust: &CatalogTrust) -> bool {
        self.at.elapsed() < PASS_KEYS_MAX_AGE
            && self.read_only == trust.review_statuses.is_some()
            && self.feed_position.is_some()
            && identity(&self.registry, &trust.registry).is_ok()
            // A failed request must not refuse the rest of the pass.
            && !matches!(self.scope_keys.get(), Some(Err(_)))
    }
}

impl RegistryPass {
    /// Like `catalog_agent::refresh`, and makes `trust` use the scope keys that
    /// this pass has read or will read first.
    pub(crate) async fn refresh(
        &self,
        trust: &mut CatalogTrust,
    ) -> Result<(), crate::HandlerError> {
        let slot = self
            .0
            .lock()
            .unwrap()
            .entry(trust.scope.clone())
            .or_default()
            .clone();
        let mut held = slot.lock().await;
        if let Some(read) = held.as_ref().filter(|read| read.usable(trust)) {
            let opened = std::mem::replace(&mut trust.registry, read.registry.clone());
            let unchanged = trust
                .apply_status_feed()
                .await
                .is_ok_and(|applied| applied.is_clean())
                && trust.feed_position == read.feed_position;
            if unchanged {
                trust.shared_scope_keys = Some(read.scope_keys.clone());
                return Ok(());
            }
            // A new status, or one these keys can't verify, may come with new
            // keys, so start over.
            trust.registry = opened;
        }
        *held = None;
        crate::catalog_agent::refresh(trust).await?;
        let scope_keys = SharedScopeKeys::default();
        trust.shared_scope_keys = Some(scope_keys.clone());
        *held = Some(ScopeRead {
            registry: trust.registry.clone(),
            read_only: trust.review_statuses.is_some(),
            feed_position: trust.feed_position,
            scope_keys,
            at: Instant::now(),
        });
        Ok(())
    }
}

impl CatalogTrust {
    // Install resolution calls this only after successfully refreshing the scope feed.
    pub(crate) fn use_install_records(&mut self, records: InstallRecords) {
        self.install = Some(records);
        self.share_scope_keys();
    }

    /// Request the scope's keys at most once for this value and its clones.
    pub(crate) fn share_scope_keys(&mut self) {
        self.shared_scope_keys.get_or_insert_with(Arc::default);
    }

    pub(super) async fn verification_keys(&self, root: Option<&str>) -> VerificationKeys {
        let fetch = || async { self.scope_keys(root).await.map(Arc::from) };
        match &self.shared_scope_keys {
            Some(keys) if self.cortexkit_root.as_deref() == root => {
                keys.get_or_init(fetch).await.clone()
            }
            _ => fetch().await,
        }
    }

    pub(super) fn remember_package(&self, package: &record::VerifiedPackage, signature: &str) {
        let Some(install) = &self.install else { return };
        if package.canonical_record.len() > 64 * 1024 {
            return;
        }
        let mut records = install.lock().unwrap();
        records
            .0
            .retain(|entry| !entry.matches(self, &package.record.name, &package.record.version));
        if records.0.len() == 256 {
            records.0.pop_front();
        }
        records.0.push_back(Entry {
            registry: self.registry.url.clone(),
            incarnation: self.registry.incarnation.clone(),
            scope: self.scope.clone(),
            name: package.record.name.clone(),
            version: package.record.version.clone(),
            record_digest: entorhinal_catalog::sha256_hex(&package.canonical_record),
            signed: Arc::new(SignedPackage {
                canonical_record: package.canonical_record.as_bytes().into(),
                signature: signature.into(),
                manifest_sha256: package.record.manifest_sha256.clone(),
                archive_sha256: package.record.archive_sha256.clone(),
            }),
        });
    }

    fn cached_package(
        &self,
        name: &str,
        version: &str,
        record_digest: Option<&str>,
    ) -> Option<Arc<SignedPackage>> {
        self.install
            .as_ref()?
            .lock()
            .unwrap()
            .0
            .iter()
            .find(|entry| {
                entry.matches(self, name, version)
                    && record_digest.is_none_or(|digest| entry.record_digest == digest)
            })
            .map(|entry| entry.signed.clone())
    }

    pub(super) async fn cached_matching_record(
        &self,
        name: &str,
        version: &str,
        text: &str,
        signature: &str,
        record: &record::Record,
    ) -> Result<(Option<record::VerifiedPackage>, HeldBlobs), NetworkError> {
        // A missing blob is a cache miss, not a refusal. Return any held bytes
        // to the caller so falling back only fetches the missing ones.
        let held = self
            .held_blobs(&record.manifest_sha256, &record.archive_sha256)
            .await?;
        let cached = match (&held.manifest, &held.archive) {
            (Some(manifest), Some(archive)) if self.install.is_some() => {
                let digest = entorhinal_catalog::sha256_hex(text);
                self.cached_package(name, version, Some(&digest))
                    .filter(|signed| {
                        signed.signature == signature
                            && signed.manifest_sha256 == record.manifest_sha256
                            && signed.archive_sha256 == record.archive_sha256
                    })
                    .map(|signed| signed.package(signed.record()?, manifest, archive))
                    .transpose()?
            }
            _ => None,
        };
        Ok((cached, held))
    }

    /// Verify a version from its cached signed record and held blobs, without
    /// fetching its listing. Nothing is written. Returns None when something
    /// needed is not held, so the caller fetches the version instead.
    pub(super) async fn verify_cached_version(
        &self,
        name: &str,
        version: &str,
        root: Option<&str>,
    ) -> Result<Option<record::VerifiedPackage>, NetworkError> {
        let Some(signed) = self.cached_package(name, version, None) else {
            return Ok(None);
        };
        let record = signed.record()?;
        let Some(held) = self.cached_status(&record, root).await? else {
            return Ok(None);
        };
        check_blocked(held.record())?;
        let keys = self.verification_keys(root).await?;
        record::verify_record_trust(
            signed.canonical(),
            &signed.signature,
            &record::Trust {
                keys: &keys,
                published_at: Some(&held.record().published_at),
            },
        )?;

        let held_blobs = self
            .held_blobs(&signed.manifest_sha256, &signed.archive_sha256)
            .await?;
        let (Some(manifest), Some(archive)) = (held_blobs.manifest, held_blobs.archive) else {
            return Ok(None);
        };
        let package = signed.package(record, &manifest, &archive)?;
        drop((manifest, archive));
        // Check that neither the status nor the selected registry changed
        // while the blobs were read.
        if self
            .cached_status(&package.record, root)
            .await?
            .as_ref()
            .map(status::HeldStatus::canonical)
            != Some(held.canonical())
        {
            return Ok(None);
        }
        Ok(Some(package))
    }

    /// The newest authenticated status known for this record. A review keeps
    /// the statuses and registry keys it just read in memory instead of saving
    /// them, so they are consulted along with the stored rows.
    async fn cached_status(
        &self,
        record: &record::Record,
        root: Option<&str>,
    ) -> Result<Option<status::HeldStatus>, CatalogError> {
        let store = self.store()?;
        let expected = self.registry.clone();
        let scope = self.scope.clone();
        let pin = status::Pin {
            name: record.name.clone(),
            version: record.version.clone(),
            archive_sha256: record.archive_sha256.clone(),
        };
        let observed = self.review_statuses.clone();
        let fingerprint = entorhinal_catalog::key_fingerprint(&record.public_key);
        let root = root.map(str::to_owned);
        sql(&self.sql, move || {
            store.catalog_trust_transaction(&scope, |current, rows, _| {
                identity(&expected, current)?;
                let (registry, rows) = observed.as_ref().map_or((current, rows), |observed| {
                    (&expected, status_for_review(rows, observed, &pin))
                });
                let held = rows
                    .iter()
                    .find(|row| {
                        row.name == pin.name
                            && row.version == pin.version
                            && row.registry_url == registry.url
                    })
                    .map(|row| restore(row, Some(registry), root.as_deref()))
                    .transpose()?;
                Ok((
                    held.filter(|held| {
                        held.record().archive_sha256 == pin.archive_sha256
                            && Some(&held.record().publisher_key) == fingerprint.as_ref()
                    }),
                    TrustWrite::default(),
                ))
            })
        })
        .await
    }
}
