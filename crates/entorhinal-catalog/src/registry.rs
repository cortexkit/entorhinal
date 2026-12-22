//! Operator-pinned roots and independently authenticated online key statements.

use crate::{is_hex, jcs, shape, time, verify_signature, Refusal, RefusalCode};
use serde::{Deserialize, Serialize};

pub const KEY_DOMAIN: &str = "ck-registry-key/v2";
pub const KEYS_SCHEMA: &str = "ck-registry-keys/v2";
const INVALID: RefusalCode = RefusalCode::StatementInvalid;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegistryRoot {
    pub root_id: String,
    pub public_key: String,
}

pub fn is_root_id(id: &str) -> bool {
    id.starts_with("root-")
        && id.len() <= 64
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegistryKeyStatement {
    pub schema: String,
    pub registry: String,
    pub root_id: String,
    pub key_id: String,
    pub public_key: String,
    pub valid_from: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compromised_from: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RegistryKeys {
    pub registry: String,
    pub pinned_roots: Vec<RegistryRoot>,
    pub held_statements: Vec<RegistryKeyStatement>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum KeyApply {
    Accepted,
    Duplicate,
}

/// Verify every statement with its pinned root, including replays. The shape
/// admits only strings and has no default-valued fields, so equal parsed
/// statements have identical canonical JSON bytes.
pub fn apply_registry_key(
    pin: &mut RegistryKeys,
    text: &str,
    signature: &str,
) -> Result<KeyApply, Refusal> {
    apply_registry_key_with(
        pin,
        text,
        |roots, root_id, canonical| {
            let root = roots
                .iter()
                .find(|root| root_id == root.root_id)
                .ok_or_else(|| Refusal::new(RefusalCode::KeyUnknown))?;
            if !verify_signature(&root.public_key, KEY_DOMAIN, canonical, signature) {
                return Err(Refusal::new(RefusalCode::SignatureInvalid));
            }
            Ok(())
        },
        |_| Ok(false),
    )
}

pub(crate) fn apply_registry_key_with(
    pin: &mut RegistryKeys,
    text: &str,
    verify_root: impl FnOnce(&[RegistryRoot], &str, &str) -> Result<(), Refusal>,
    is_list_root: impl FnOnce(&str) -> Result<bool, Refusal>,
) -> Result<KeyApply, Refusal> {
    let invalid = |field| Refusal::field(INVALID, field);
    let s = shape(
        text,
        KEY_DOMAIN,
        &[
            "schema",
            "registry",
            "root_id",
            "key_id",
            "public_key",
            "valid_from",
        ],
        &["compromised_from"],
        INVALID,
    )?;
    for field in ["registry", "key_id"] {
        if !s[field].as_str().is_some_and(|s| !s.is_empty()) {
            return Err(invalid(field));
        }
    }
    if !s["root_id"].as_str().is_some_and(is_root_id) {
        return Err(invalid("root_id"));
    }
    if !s["public_key"].as_str().is_some_and(|key| is_hex(key, 64)) {
        return Err(invalid("public_key"));
    }
    if !s["valid_from"].as_str().is_some_and(time) {
        return Err(invalid("valid_from"));
    }
    if s.get("compromised_from")
        .is_some_and(|v| !v.as_str().is_some_and(time))
    {
        return Err(invalid("compromised_from"));
    }
    if s["registry"] != pin.registry {
        return Err(Refusal::field(RefusalCode::RecordMismatch, "registry"));
    }
    let canonical = jcs::to_string(&s).map_err(|_| invalid("json"))?;
    let s: RegistryKeyStatement = serde_json::from_value(s).map_err(|_| invalid("json"))?;
    verify_root(&pin.pinned_roots, &s.root_id, &canonical)?;
    let held = &pin.held_statements;
    // A held online key may now appear in the fleet list; replay must not
    // authorize its use in both roles.
    if is_list_root(&s.public_key)? {
        return Err(Refusal::field(RefusalCode::KeyConflict, "public_key"));
    }
    if held.contains(&s) {
        return Ok(KeyApply::Duplicate);
    }
    let conflict = |field| Refusal::field(RefusalCode::KeyConflict, field);
    if s.key_id.starts_with("root-")
        || held
            .iter()
            .any(|k| k.key_id == s.key_id && k.public_key != s.public_key)
    {
        return Err(conflict("key_id"));
    }
    if pin
        .pinned_roots
        .iter()
        .any(|k| k.public_key == s.public_key)
        || held
            .iter()
            .any(|k| k.public_key == s.public_key && k.key_id != s.key_id)
    {
        return Err(conflict("public_key"));
    }
    if let Some(at) = &s.compromised_from {
        if held.iter().any(|k| {
            k.key_id == s.key_id && k.compromised_from.as_ref().is_some_and(|prior| prior != at)
        }) {
            return Err(conflict("compromised_from"));
        }
    }
    pin.held_statements.push(s);
    Ok(KeyApply::Accepted)
}
