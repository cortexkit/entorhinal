use super::*;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

pub(crate) type InstallRecords = Arc<Mutex<VerifiedRecords>>;

struct SignedPackage {
    package: record::VerifiedPackage,
    signature: String,
}

struct Entry {
    registry: String,
    incarnation: String,
    scope: String,
    record_digest: String,
    signed: Arc<SignedPackage>,
}

// Keep at most 256 records, each with a manifest limited by the transport and
// a canonical record no larger than 64 KiB. No archive bytes or status are cached.
#[derive(Default)]
pub(crate) struct VerifiedRecords(VecDeque<Entry>);

impl Entry {
    fn matches(&self, trust: &CatalogTrust, name: &str, version: &str) -> bool {
        self.registry == trust.registry.url
            && self.incarnation == trust.registry.incarnation
            && self.scope == trust.scope
            && self.signed.package.record.name == name
            && self.signed.package.record.version == version
    }
}

pub(super) struct InstallVerification {
    records: InstallRecords,
    keys: Option<Result<Arc<[statements::ScopeKey]>, NetworkError>>,
}

impl CatalogTrust {
    // Install resolution calls this only after successfully refreshing the scope feed.
    pub(crate) fn use_install_records(&mut self, records: InstallRecords) {
        self.install = Some(InstallVerification {
            records,
            keys: None,
        });
    }

    pub(super) async fn verification_keys(
        &mut self,
        root: Option<&str>,
    ) -> Result<Arc<[statements::ScopeKey]>, NetworkError> {
        if self.install.is_none() || self.cortexkit_root.as_deref() != root {
            return self.scope_keys(root).await.map(Arc::from);
        }
        if let Some(keys) = self
            .install
            .as_ref()
            .and_then(|install| install.keys.as_ref())
        {
            return keys.clone();
        }
        let keys = self.scope_keys(root).await.map(Arc::from);
        if let Some(install) = &mut self.install {
            install.keys = Some(keys.clone());
        }
        keys
    }

    pub(super) fn remember_package(&self, package: &record::VerifiedPackage, signature: &str) {
        let Some(install) = &self.install else { return };
        if package.canonical_record.len() > 64 * 1024 {
            return;
        }
        let mut records = install.records.lock().unwrap();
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
            record_digest: entorhinal_catalog::sha256_hex(&package.canonical_record),
            signed: Arc::new(SignedPackage {
                package: package.clone(),
                signature: signature.into(),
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
            .records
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

    pub(super) fn cached_matching_record(
        &self,
        name: &str,
        version: &str,
        text: &str,
        signature: &str,
    ) -> Option<record::VerifiedPackage> {
        self.install.as_ref()?;
        let digest = entorhinal_catalog::sha256_hex(text);
        let signed = self.cached_package(name, version, Some(&digest))?;
        (signed.signature == signature).then(|| signed.package.clone())
    }

    pub(super) async fn verify_cached_version(
        &mut self,
        name: &str,
        version: &str,
        root: Option<&str>,
    ) -> Result<Option<record::VerifiedPackage>, NetworkError> {
        let Some(signed) = self.cached_package(name, version, None) else {
            return Ok(None);
        };
        let record = &signed.package.record;
        let Some(held) = self.cached_status(record, root).await? else {
            return Ok(None);
        };
        check_blocked(held.record())?;
        let keys = self.verification_keys(root).await?;
        record::verify_record_trust(
            &signed.package.canonical_record,
            &signed.signature,
            &record::Trust {
                keys: &keys,
                published_at: Some(&held.record().published_at),
            },
        )?;

        let held_blobs = self.held_blobs(record).await?;
        if held_blobs.manifest.is_none() || held_blobs.archive.is_none() {
            return Ok(None);
        }
        drop(held_blobs);
        // The archive structure and file digests were checked when this record
        // entered the cache. Both blobs have just been hashed again by digest.
        // Check that neither the status nor the selected registry changed
        // while the blobs were read.
        if self
            .cached_status(record, root)
            .await?
            .as_ref()
            .map(status::HeldStatus::canonical)
            != Some(held.canonical())
        {
            return Ok(None);
        }
        Ok(Some(signed.package.clone()))
    }

    async fn cached_status(
        &self,
        record: &record::Record,
        root: Option<&str>,
    ) -> Result<Option<status::HeldStatus>, CatalogError> {
        let store = self.store()?;
        let expected = self.registry.clone();
        let scope = self.scope.clone();
        let (name, version) = (record.name.clone(), record.version.clone());
        let archive = record.archive_sha256.clone();
        let fingerprint = entorhinal_catalog::key_fingerprint(&record.public_key);
        let root = root.map(str::to_owned);
        sql(&self.sql, move || {
            store.catalog_trust_transaction(&scope, |current, rows, _| {
                identity(&expected, current)?;
                let held = rows
                    .iter()
                    .find(|row| {
                        row.name == name
                            && row.version == version
                            && row.registry_url == current.url
                    })
                    .map(|row| restore(row, Some(current), root.as_deref()))
                    .transpose()?;
                Ok((
                    held.filter(|held| {
                        held.record().archive_sha256 == archive
                            && Some(&held.record().publisher_key) == fingerprint.as_ref()
                    }),
                    TrustWrite::default(),
                ))
            })
        })
        .await
    }
}
