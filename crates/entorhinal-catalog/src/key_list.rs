//! Fleet-list verification for the built-in registry and publisher certificates.
//! The caller supplies a list already verified under its trusted fleet root.

use crate::defaults::{self, VerifiedDefaults};
use crate::registry::{self, KeyApply, RegistryKeys};
use crate::statements::{self, KeyCert, KEY_CERT_DOMAIN};
use crate::status::{self, Pin, StatusRecord};
use crate::{decode_hex, signing_input, verify_signature_with_key, Refusal, RefusalCode};
use cortexkit_trust::{CatalogKind, HistoryEvidence, Purpose, RefusalKind, VerifiedKeyList};
use ed25519_dalek::VerifyingKey;
use serde::Deserialize;
use sha2::{Digest, Sha256};

const REGISTRY: &str = "https://catalog.cortexkit.io";

/// A history exception allows replay of an exact record, never a new write or grant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyUse {
    New,
    Historical,
}

/// Hash the catalog signing input followed by the raw signature bytes.
pub fn catalog_record_digest(
    schema: &str,
    canonical: &str,
    signature_hex: &str,
) -> Result<[u8; 32], Refusal> {
    let signature = decode_hex::<64>(signature_hex).ok_or_else(signature_invalid)?;
    let mut digest = Sha256::new();
    digest.update(signing_input(schema, canonical));
    digest.update(signature);
    Ok(digest.finalize().into())
}

fn signature_invalid() -> Refusal {
    Refusal::new(RefusalCode::SignatureInvalid)
}

fn lookup_refusal(refusal: cortexkit_trust::Refusal) -> Refusal {
    Refusal::new(match refusal.kind {
        RefusalKind::UnknownKey => RefusalCode::KeyUnknown,
        // A known closed key is unusable without the exact approved evidence.
        RefusalKind::Compromised
        | RefusalKind::NotActive
        | RefusalKind::NoHistoryException
        | RefusalKind::HistoryMismatch => RefusalCode::KeyRevoked,
        _ => RefusalCode::SignerNotAllowed,
    })
}

struct SignedRecord<'a> {
    schema: &'a str,
    canonical: &'a str,
    signature: &'a str,
}

impl SignedRecord<'_> {
    fn digest(&self) -> Result<[u8; 32], Refusal> {
        catalog_record_digest(self.schema, self.canonical, self.signature)
    }

    fn verify(&self, key: &VerifyingKey) -> Result<(), Refusal> {
        if !verify_signature_with_key(key, self.schema, self.canonical, self.signature) {
            return Err(signature_invalid());
        }
        Ok(())
    }

    fn verify_root(
        &self,
        list: &VerifiedKeyList,
        mode: KeyUse,
        root_id: &str,
        kind: CatalogKind,
    ) -> Result<(), Refusal> {
        let purpose = Purpose::CatalogRoot;
        let key = match list.for_new(&purpose, root_id) {
            Ok(key) => key,
            Err(error)
                if mode == KeyUse::Historical
                    && matches!(
                        error.kind,
                        RefusalKind::NotActive | RefusalKind::Compromised
                    ) =>
            {
                let evidence = HistoryEvidence::CatalogRecord {
                    kind,
                    sha256: self.digest()?,
                };
                list.for_history(&purpose, root_id, &evidence)
                    .map_err(lookup_refusal)?
            }
            Err(error) => return Err(lookup_refusal(error)),
        };
        self.verify(&key)
    }
}

/// Apply an online key statement for the built-in registry. Fleet keys never
/// substitute for another registry's pinned roots.
pub fn apply_registry_key_with_list(
    pin: &mut RegistryKeys,
    text: &str,
    signature: &str,
    list: &VerifiedKeyList,
    mode: KeyUse,
) -> Result<KeyApply, Refusal> {
    if pin.registry != REGISTRY {
        return Err(Refusal::field(RefusalCode::RecordMismatch, "registry"));
    }
    registry::apply_registry_key_with(
        pin,
        text,
        |_, root_id, canonical| {
            SignedRecord {
                schema: registry::KEY_DOMAIN,
                canonical,
                signature,
            }
            .verify_root(list, mode, root_id, CatalogKind::RegistryKey)
        },
        |public_key| is_list_root(list, public_key),
    )
}

fn is_list_root(list: &VerifiedKeyList, public_key: &str) -> Result<bool, Refusal> {
    #[derive(Deserialize)]
    struct Document {
        keys: Vec<Entry>,
    }
    #[derive(Deserialize)]
    struct Entry {
        purpose: String,
        public_key: String,
    }
    // This projection only reserves key material; signer authorization still
    // comes from the verified list's purpose- and state-aware lookups.
    let doc: Document = serde_json::from_slice(list.document_bytes())
        .map_err(|_| Refusal::new(RefusalCode::StatementInvalid))?;
    Ok(doc
        .keys
        .iter()
        .any(|entry| entry.purpose == "catalog-root" && entry.public_key == public_key))
}

/// Verify a built-in registry defaults statement and its detached signature.
pub fn verify_defaults_with_list(
    text: &str,
    signature: &str,
    list: &VerifiedKeyList,
    mode: KeyUse,
) -> Result<VerifiedDefaults, Refusal> {
    defaults::verify_statement_with(text, REGISTRY, |root_id, canonical| {
        SignedRecord {
            schema: defaults::DOMAIN,
            canonical,
            signature,
        }
        .verify_root(list, mode, root_id, CatalogKind::Defaults)?;
        Ok(signature.into())
    })
}

/// Authenticate a root-signed tombstone for a pinned built-in registry version.
/// This checks a proof, not a transition: missing or unverified proof must never
/// clear a previously accepted permanent tombstone.
pub fn verify_tombstone_with_list(
    text: &str,
    signature: &str,
    pin: &Pin,
    list: &VerifiedKeyList,
    mode: KeyUse,
) -> Result<StatusRecord, Refusal> {
    status::verify_tombstone_with(text, pin, |root_id, canonical| {
        SignedRecord {
            schema: status::DOMAIN,
            canonical,
            signature,
        }
        .verify_root(list, mode, root_id, CatalogKind::Tombstone)
    })
}

/// Verify a first-party publisher certificate and return the authenticated issuer ID.
pub fn verify_key_cert_with_list(
    text: &str,
    signature: &str,
    list: &VerifiedKeyList,
    mode: KeyUse,
) -> Result<(String, KeyCert), Refusal> {
    statements::verify_key_cert_with(text, |canonical| {
        let record = SignedRecord {
            schema: KEY_CERT_DOMAIN,
            canonical,
            signature,
        };
        let active = list.publisher_for_new();
        if mode == KeyUse::New {
            let (id, key) = active.map_err(lookup_refusal)?;
            record.verify(&key)?;
            return Ok(id.key_id.clone());
        }
        // A v1 certificate has no issuer ID. An active issuer is only a match
        // if its signature verifies; otherwise the digest can name a prior one.
        if let Some((id, _)) = active.ok().filter(|(_, key)| record.verify(key).is_ok()) {
            return Ok(id.key_id.clone());
        }
        let (id, key) = list
            .publisher_for_history(&record.digest()?)
            .map_err(lookup_refusal)?;
        record.verify(&key)?;
        Ok(id.key_id.clone())
    })
}
