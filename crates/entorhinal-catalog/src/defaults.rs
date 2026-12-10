//! Reader and selection rules for registry-signed project pack defaults.

use crate::record::{Manifest, MemoryRole};
use crate::status::StatusKey;
use crate::{
    jcs, names, positive, shape, time, verify_signature, Refusal, RefusalCode, RollbackReason,
};
use serde_json::Value;
use std::collections::BTreeMap;

pub const DOMAIN: &str = "ck-catalog-defaults/v1";
const INVALID: RefusalCode = RefusalCode::StatementInvalid;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedDefaults {
    seq: u64,
    canonical: String,
    signature: String,
    defaults: BTreeMap<String, String>,
}

impl VerifiedDefaults {
    pub fn seq(&self) -> u64 {
        self.seq
    }

    pub fn canonical(&self) -> &str {
        &self.canonical
    }

    pub fn defaults(&self) -> &BTreeMap<String, String> {
        &self.defaults
    }

    pub fn signature(&self) -> &str {
        &self.signature
    }

    /// A duplicate leaves the held statement unchanged, regardless of wire formatting.
    pub fn advances(&self, held_seq: u64, held_canonical: &str) -> Result<bool, Refusal> {
        let reason = if self.seq < held_seq {
            RollbackReason::LowerSequence
        } else if self.seq == held_seq && self.canonical != held_canonical {
            RollbackReason::SameSequenceOtherBytes
        } else {
            return Ok(self.seq != held_seq);
        };
        Err(Refusal::rollback(reason))
    }
}

fn invalid(field: &str) -> Refusal {
    Refusal::field(INVALID, field)
}

// Match the catalog reference for defaults display text and persona option
// titles: reject controls, line separators and bidirectional formatting
// characters anywhere, and ECMAScript trim whitespace at the edges.
pub(crate) fn is_display_text(text: &str, max_bytes: usize) -> bool {
    let trim_whitespace = |ch| {
        matches!(ch,
            '\u{0009}'..='\u{000D}' | ' ' | '\u{00A0}' | '\u{1680}' | '\u{2000}'..='\u{200A}'
            | '\u{2028}' | '\u{2029}' | '\u{202F}' | '\u{205F}' | '\u{3000}' | '\u{FEFF}'
        )
    };
    !text.is_empty()
        && text.len() <= max_bytes
        && !text.chars().any(|ch| {
            ch.is_control()
                || matches!(ch,
                    '\u{061C}' | '\u{200E}' | '\u{200F}' | '\u{2028}'..='\u{202E}'
                    | '\u{2066}'..='\u{2069}'
                )
        })
        && text == text.trim_matches(trim_whitespace)
}

fn check_display_map(
    statement: &Value,
    field: &str,
    max_bytes: usize,
    defaults: &BTreeMap<String, String>,
) -> Result<(), Refusal> {
    let Some(value) = statement.get(field) else {
        return Ok(());
    };
    let entries = value
        .as_object()
        .filter(|entries| !entries.is_empty())
        .ok_or_else(|| invalid(field))?;
    for (domain, text) in entries {
        if !defaults.contains_key(domain)
            || !text
                .as_str()
                .is_some_and(|text| is_display_text(text, max_bytes))
        {
            return Err(invalid(&format!("{field}.{domain}")));
        }
    }
    Ok(())
}

fn valid_time(s: &str) -> bool {
    if !time(s) {
        return false;
    }
    let part = |start, end| s[start..end].parse::<u32>().expect("timestamp digits");
    let year = part(0, 4);
    let days = match part(5, 7) {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400)) => {
            29
        }
        2 => 28,
        _ => return false,
    };
    (1..=days).contains(&part(8, 10)) && part(11, 13) < 24 && part(14, 16) < 60 && part(17, 19) < 60
}

/// Bind the start of the defaults signing window to the pinned key's signed
/// genesis statement. Status holds may use a bare pin without this timestamp.
pub fn bind_genesis(registry: &str, keys: &mut [StatusKey], link: &Value) -> Result<(), Refusal> {
    const KEY_DOMAIN: &str = "ck-registry-key/v1";
    let pin = keys
        .first_mut()
        .ok_or_else(|| Refusal::new(RefusalCode::KeyNotValid))?;
    let canonical = jcs::to_string(&link["statement"]).map_err(|_| invalid("json"))?;
    let statement = shape(
        &canonical,
        KEY_DOMAIN,
        &["schema", "registry", "key_id", "public_key", "valid_from"],
        &[],
        INVALID,
    )?;
    if statement["registry"] != registry
        || statement["key_id"] != pin.key_id
        || statement["public_key"] != pin.public_key
    {
        return Err(Refusal::new(RefusalCode::KeyNotValid));
    }
    if !link["signature"].as_str().is_some_and(|signature| {
        verify_signature(&pin.public_key, KEY_DOMAIN, &canonical, signature)
    }) {
        return Err(Refusal::new(RefusalCode::SignatureInvalid));
    }
    pin.valid_from = Some(
        statement["valid_from"]
            .as_str()
            .filter(|time| valid_time(time))
            .ok_or_else(|| invalid("valid_from"))?
            .into(),
    );
    for pair in keys.windows(2) {
        let valid_from = pair[1]
            .valid_from
            .as_deref()
            .filter(|time| valid_time(time));
        if valid_from.is_none() || pair[0].valid_from.as_deref() >= valid_from {
            return Err(Refusal::new(RefusalCode::KeyNotValid));
        }
    }
    Ok(())
}

/// Verify against a registry key chain that has already been checked against its pin.
pub fn verify(body: &str, registry: &str, keys: &[StatusKey]) -> Result<VerifiedDefaults, Refusal> {
    let envelope = jcs::parse(body).map_err(|_| invalid("json"))?;
    let fields = envelope.as_object().ok_or_else(|| invalid("json"))?;
    for field in fields.keys() {
        if !["schema", "statement", "signature"].contains(&field.as_str()) {
            return Err(invalid(field));
        }
    }
    for field in ["schema", "statement", "signature"] {
        if !fields.contains_key(field) {
            return Err(invalid(field));
        }
    }
    if envelope["schema"] != DOMAIN {
        return Err(invalid("schema"));
    }
    let canonical = jcs::to_string(&envelope["statement"]).map_err(|_| invalid("json"))?;
    let statement = shape(
        &canonical,
        DOMAIN,
        &[
            "schema",
            "registry",
            "registry_key_id",
            "seq",
            "issued_at",
            "defaults",
        ],
        &["titles", "summaries"],
        INVALID,
    )?;
    if statement["registry"] != registry {
        return Err(Refusal::field(RefusalCode::RecordMismatch, "registry"));
    }
    let key_id = statement["registry_key_id"]
        .as_str()
        .filter(|id| !id.is_empty())
        .ok_or_else(|| invalid("registry_key_id"))?;
    let seq = positive(&statement["seq"]).ok_or_else(|| invalid("seq"))?;
    let issued_at = statement["issued_at"]
        .as_str()
        .filter(|s| valid_time(s))
        .ok_or_else(|| invalid("issued_at"))?;
    let defaults: BTreeMap<String, String> =
        serde_json::from_value(statement["defaults"].clone()).map_err(|_| invalid("defaults"))?;
    if !defaults
        .iter()
        .all(|(domain, name)| names::canonical(domain) && names::canonical(name))
    {
        return Err(invalid("defaults"));
    }
    check_display_map(&statement, "titles", 40, &defaults)?;
    check_display_map(&statement, "summaries", 160, &defaults)?;
    let key = keys
        .iter()
        .rfind(|key| {
            key.valid_from
                .as_deref()
                .is_none_or(|from| from <= issued_at)
        })
        .filter(|key| key.key_id == key_id)
        .ok_or_else(|| Refusal::new(RefusalCode::KeyNotValid))?;
    let signature = envelope["signature"]
        .as_str()
        .filter(|signature| verify_signature(&key.public_key, DOMAIN, &canonical, signature))
        .ok_or_else(|| Refusal::new(RefusalCode::SignatureInvalid))?;
    Ok(VerifiedDefaults {
        seq,
        canonical,
        signature: signature.into(),
        defaults,
    })
}

/// An unset reply never carries an instruction to erase an accepted statement.
pub fn is_unset_reply(body: &str) -> bool {
    jcs::parse(body).is_ok_and(|body| body["error"]["code"] == "defaults_unset")
}

/// Facts supplied by the caller after package trust and status verification.
pub struct PackCandidate<'a> {
    pub manifest: &'a Manifest,
    pub root_certified: bool,
    pub newest_non_blocked: bool,
}

/// The signed mapping and the publisher's verified manifest must agree.
pub fn accepts(domain: &str, mapped_name: &str, candidate: PackCandidate<'_>) -> bool {
    let manifest = candidate.manifest;
    mapped_name.starts_with("@cortexkit/")
        && candidate.root_certified
        && candidate.newest_non_blocked
        && manifest.name == mapped_name
        && manifest
            .memory_profile()
            .ok()
            .flatten()
            .is_some_and(|body| {
                body.role == MemoryRole::Project
                    && body
                        .default_for
                        .is_some_and(|domains| domains.contains(&domain))
            })
}

#[derive(serde::Deserialize)]
pub struct HeldDefaults {
    pub defaults: BTreeMap<String, String>,
    #[serde(default)]
    pub titles: BTreeMap<String, String>,
    #[serde(default)]
    pub summaries: BTreeMap<String, String>,
}

/// Read the mapping and display text from already verified and stored canonical bytes.
pub fn held_defaults(canonical: &str) -> Result<HeldDefaults, serde_json::Error> {
    serde_json::from_str(canonical)
}

/// Read the mapping from already verified and stored canonical bytes.
pub fn held_mapping(canonical: &str) -> Result<BTreeMap<String, String>, serde_json::Error> {
    held_defaults(canonical).map(|held| held.defaults)
}

#[cfg(test)]
mod tests {
    use super::is_display_text;

    #[test]
    fn catalog_defaults_display_text_uses_utf8_bytes_and_ecmascript_trim() {
        assert!(is_display_text(&"é".repeat(20), 40));
        assert!(!is_display_text(&"é".repeat(21), 40));
        for text in [
            "",
            " Software",
            "Software\u{FEFF}",
            "Soft\u{007F}ware",
            "Soft\u{0085}ware",
            "Soft\u{2028}ware",
            "Soft\u{2029}ware",
            "Soft\u{061C}ware",
            "Soft\u{200E}ware",
            "Soft\u{200F}ware",
            "Soft\u{202A}ware",
            "Soft\u{202E}ware",
            "Soft\u{2066}ware",
            "Soft\u{2069}ware",
        ] {
            assert!(!is_display_text(text, 40), "{text:?}");
        }
        assert!(is_display_text("Software\u{00A0}engineering", 40));
    }
}
