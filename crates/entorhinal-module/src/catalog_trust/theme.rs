use super::*;

pub(crate) struct ThemeProof {
    pub registry: CatalogRegistry,
    pub status: CatalogStatus,
    pub archive: Vec<u8>,
    pub manifest: record::Manifest,
    pub first_party: bool,
}

pub(crate) struct ThemeRelease {
    pub registry: CatalogRegistry,
    pub status: CatalogStatus,
    pub archive_sha256: String,
    publisher_key: String,
    entry: Value,
}

fn pin(name: &str, version: &str, archive_sha256: &str) -> status::Pin {
    status::Pin {
        name: name.into(),
        version: version.into(),
        archive_sha256: archive_sha256.into(),
    }
}

fn accept_theme_status(
    registry: &CatalogRegistry,
    prior: &[CatalogStatus],
    text: &str,
    signature: &str,
    pin: &status::Pin,
) -> Result<status::AppliedStatus, CatalogError> {
    accept(registry, prior, text, signature, pin, None).map_err(|error| {
        // A lower sequence is reported only after both statuses verify. The
        // last authenticated removal is still the fact the caller needs.
        if error.code == "feed_rollback"
            && error
                .detail
                .as_ref()
                .is_some_and(|detail| detail["reason"] == "lower_sequence")
            && serde_json::from_str::<status::StatusRecord>(text)
                .is_ok_and(|s| s.state == status::State::Available)
            && prior.first().is_some_and(|held| {
                serde_json::from_str::<status::StatusRecord>(&held.canonical).is_ok_and(|s| {
                    matches!(s.state, status::State::Revoked | status::State::Tombstoned)
                })
            })
        {
            CatalogError::new(
                "package_removed",
                "The catalog removed this version of the theme.",
            )
        } else {
            error
        }
    })
}

pub(crate) fn accept_theme_proof(
    current: &CatalogRegistry,
    expected: &CatalogRegistry,
    prior: Option<&CatalogStatus>,
    candidate: &CatalogStatus,
    archive_sha256: &str,
) -> Result<status::State, CatalogError> {
    identity(expected, current)?;
    let pin = pin(&candidate.name, &candidate.version, archive_sha256);
    let prior = prior.map_or(&[][..], std::slice::from_ref);
    Ok(accept_theme_status(
        current,
        prior,
        &candidate.canonical,
        &candidate.signature,
        &pin,
    )?
    .held
    .record()
    .state)
}

impl CatalogTrust {
    pub(crate) fn theme_client(&self) -> &RegistryClient {
        &self.client
    }

    async fn theme_listing(&self, name: &str) -> Result<Value, NetworkError> {
        let mapped = names::map_name(name).map_err(|_| mismatch("name"))?;
        let bytes = self
            .client
            .fetch_theme(
                &format!("v1/packages/{}/{}", mapped.scope, mapped.name),
                false,
            )
            .await?
            .ok_or_else(|| {
                CatalogError::new("version_unknown", "The catalog does not have that theme.")
            })?;
        Ok(strict(&bytes)?)
    }

    async fn theme_status_entry(
        &mut self,
        entry: &Value,
        pin: &status::Pin,
        prior: Option<&CatalogStatus>,
    ) -> Result<status::HeldStatus, NetworkError> {
        let text = document(&entry["status"]["record"])?;
        let sig = entry["status"]["signature"].as_str().unwrap_or_default();
        let prior = prior.map_or(&[][..], std::slice::from_ref);
        let verify =
            |registry: &CatalogRegistry| accept_theme_status(registry, prior, &text, sig, pin);
        match verify(&self.registry) {
            Err(error) if error.code == "key_unknown" => {
                self.refresh_registry_keys().await?;
                Ok(verify(&self.registry)?.held)
            }
            other => Ok(other?.held),
        }
    }

    pub(crate) async fn poll_theme_status(
        &mut self,
        prior: &CatalogStatus,
        archive_sha256: &str,
    ) -> Result<CatalogStatus, NetworkError> {
        let reply = self.theme_listing(&prior.name).await?;
        let entry = version_entry(&reply, &prior.name, &prior.version)?;
        let pin = pin(&prior.name, &prior.version, archive_sha256);
        let held = self.theme_status_entry(entry, &pin, Some(prior)).await?;
        Ok(row(
            &held,
            entry["status"]["signature"].as_str().unwrap_or_default(),
            &self.registry.url,
        ))
    }

    pub(crate) async fn prepare_theme(
        &mut self,
        name: &str,
        version: &str,
        prior: Option<&CatalogStatus>,
    ) -> Result<ThemeRelease, NetworkError> {
        let reply = self.theme_listing(name).await?;
        let entry = version_entry(&reply, name, version)?;
        let archive_sha256 = entry["record"]["archive_sha256"]
            .as_str()
            .ok_or_else(|| mismatch("archive_sha256"))?;
        let held = self
            .theme_status_entry(entry, &pin(name, version, archive_sha256), prior)
            .await?;
        Ok(ThemeRelease {
            registry: self.registry.clone(),
            status: row(
                &held,
                entry["status"]["signature"].as_str().unwrap_or_default(),
                &self.registry.url,
            ),
            archive_sha256: archive_sha256.into(),
            publisher_key: held.record().publisher_key.clone(),
            entry: entry.clone(),
        })
    }

    pub(crate) async fn download_theme(
        &self,
        release: ThemeRelease,
    ) -> Result<ThemeProof, NetworkError> {
        let ThemeRelease {
            registry,
            status,
            archive_sha256,
            publisher_key,
            entry,
        } = release;
        let version = &status.version;
        let mapped = names::map_name(&status.name).map_err(|_| mismatch("name"))?;
        // The registry is chosen by the local Catalog mapping, but the keys are
        // proved for the theme's actual publisher, not for the mapping's scope.
        let scope = format!("@{}", mapped.scope);
        let first_party = uses_cortexkit_root(&scope, self.cortexkit_root.as_deref());
        let keys = scope_keys(
            &strict(
                &self
                    .client
                    .fetch_json(&format!("v1/scopes/{}", mapped.scope))
                    .await?,
            )?,
            &mapped.scope,
            self.cortexkit_root.as_deref(),
        )?;
        let trust = record::Trust {
            keys: &keys,
            published_at: Some(&status.published_at),
        };
        let text = document(&entry["record"])?;
        let signature = entry["signature"].as_str().unwrap_or_default().to_owned();
        record::verify_record_trust(&text, &signature, &trust)?;
        if entry["record"]["public_key"]
            .as_str()
            .and_then(entorhinal_catalog::key_fingerprint)
            .as_deref()
            != Some(publisher_key.as_str())
        {
            return Err(mismatch("publisher_key").into());
        }
        let manifest = self
            .client
            .fetch_manifest(&format!(
                "v1/packages/{}/{}/{version}/ck.json",
                mapped.scope, mapped.name
            ))
            .await?;
        let archive = self.client.fetch_archive_bytes(&archive_sha256).await?;
        sql(&self.sql, move || {
            let verified = record::verify_record(
                &text,
                &signature,
                &manifest,
                &archive,
                &record::Trust {
                    keys: &keys,
                    published_at: Some(&status.published_at),
                },
            )?;
            Ok(ThemeProof {
                registry,
                status,
                archive,
                manifest: verified.manifest,
                first_party,
            })
        })
        .await
        .map_err(Into::into)
    }
}
