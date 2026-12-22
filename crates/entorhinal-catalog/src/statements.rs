//! Publisher key certificates, rotations, and state change requests.
use crate::status::State;
use crate::{is_hex, jcs, names, positive, shape, time, verify_signature, Refusal, RefusalCode};
use serde::{Deserialize, Serialize};
use serde_json::Value;
const INVALID: RefusalCode = RefusalCode::StatementInvalid;
fn invalid(f: &str) -> Refusal {
    Refusal::field(INVALID, f)
}
fn string<'a>(s: &'a Value, f: &str) -> Result<&'a str, Refusal> {
    s[f].as_str().ok_or_else(|| invalid(f))
}
fn key<'a>(s: &'a Value, f: &str) -> Result<&'a str, Refusal> {
    let k = string(s, f)?;
    if !is_hex(k, 64) {
        return Err(invalid(f));
    }
    Ok(k)
}
fn timestamp<'a>(s: &'a Value, f: &str) -> Result<&'a str, Refusal> {
    let t = string(s, f)?;
    if !time(t) {
        return Err(invalid(f));
    }
    Ok(t)
}
fn canonical(s: &Value) -> Result<String, Refusal> {
    jcs::to_string(s).map_err(|_| invalid("json"))
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Revocation {
    pub reason: String,
    pub compromise_from: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ScopeKey {
    pub public_key: String,
    pub valid_from: String,
    pub valid_until: Option<String>,
    pub revocation: Option<Revocation>,
}
impl ScopeKey {
    pub fn covers(&self, at: &str) -> bool {
        window_covers(&self.valid_from, self.valid_until.as_deref(), at)
    }
}
pub fn window_covers(from: &str, until: Option<&str>, at: &str) -> bool {
    at >= from && until.is_none_or(|u| at < u)
}
fn current(keys: &[ScopeKey], pk: &str) -> Result<(), Refusal> {
    let k = keys
        .iter()
        .find(|k| k.public_key == pk)
        .ok_or_else(|| Refusal::new(RefusalCode::KeyUnknown))?;
    if k.revocation.is_some() {
        return Err(Refusal::new(RefusalCode::KeyRevoked));
    }
    if k.valid_until.is_some() {
        return Err(Refusal::new(RefusalCode::KeyNotValid));
    }
    Ok(())
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct KeyRotation {
    pub schema: String,
    pub scope: String,
    pub old_key: String,
    pub new_key: String,
}
pub fn verify_key_rotation(
    text: &str,
    old_sig: &str,
    new_sig: &str,
    scope: &str,
    keys: &[ScopeKey],
    ever: &[String],
) -> Result<KeyRotation, Refusal> {
    let s = shape(
        text,
        "ck-key-rotation/v1",
        &["schema", "scope", "old_key", "new_key"],
        &[],
        INVALID,
    )?;
    let scoped = string(&s, "scope")?;
    if !names::part(scoped) || scoped.len() > names::SCOPE_MAX {
        return Err(invalid("scope"));
    }
    let old = key(&s, "old_key")?;
    let new = key(&s, "new_key")?;
    if new == old {
        return Err(invalid("new_key"));
    }
    if scoped != scope {
        return Err(Refusal::field(RefusalCode::RecordMismatch, "scope"));
    }
    let bytes = canonical(&s)?;
    for (pk, sig, f) in [
        (old, old_sig, "old_signature"),
        (new, new_sig, "new_signature"),
    ] {
        if !verify_signature(pk, "ck-key-rotation/v1", &bytes, sig) {
            return Err(Refusal::field(RefusalCode::SignatureInvalid, f));
        }
    }
    current(keys, old)?;
    if ever.iter().any(|k| k == new) {
        return Err(Refusal::new(RefusalCode::KeyReused));
    }
    serde_json::from_value(s).map_err(|_| invalid("json"))
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct KeyCert {
    pub schema: String,
    pub scope: String,
    pub public_key: String,
    pub valid_from: String,
    pub valid_until: Option<String>,
}
pub(crate) const KEY_CERT_DOMAIN: &str = "ck-key-cert/v1";

pub fn verify_key_cert(text: &str, sig: &str, root: &str) -> Result<KeyCert, Refusal> {
    let ((), cert) = verify_key_cert_with(text, |text| {
        if !verify_signature(root, KEY_CERT_DOMAIN, text, sig) {
            return Err(Refusal::new(RefusalCode::SignatureInvalid));
        }
        Ok(())
    })?;
    Ok(cert)
}

pub(crate) fn verify_key_cert_with<T>(
    text: &str,
    verify_issuer: impl FnOnce(&str) -> Result<T, Refusal>,
) -> Result<(T, KeyCert), Refusal> {
    let s = shape(
        text,
        KEY_CERT_DOMAIN,
        &["schema", "scope", "public_key", "valid_from", "valid_until"],
        &[],
        INVALID,
    )?;
    if s["scope"] != "cortexkit" {
        return Err(invalid("scope"));
    }
    key(&s, "public_key")?;
    let from = timestamp(&s, "valid_from")?;
    if !s["valid_until"].is_null() && timestamp(&s, "valid_until")? <= from {
        return Err(invalid("valid_until"));
    }
    let issuer = verify_issuer(&canonical(&s)?)?;
    let cert = serde_json::from_value(s).map_err(|_| invalid("json"))?;
    Ok((issuer, cert))
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Action {
    Withdraw,
    Unwithdraw,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StatusRequest {
    pub schema: String,
    pub action: Action,
    pub name: String,
    pub version: String,
    pub archive_sha256: String,
    pub reason: Option<String>,
    pub after_sequence: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RequestPath {
    pub action: Action,
    pub name: String,
    pub version: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct VersionStatus {
    pub archive_sha256: String,
    pub sequence: u64,
    pub state: State,
}
#[derive(Clone, Debug, Serialize)]
pub struct NextStatus {
    pub sequence: u64,
    pub state: State,
}
/// Apply a publisher's withdraw or unwithdraw request at `request_time`, the
/// registry's clock when the request arrived. The signing key must be
/// unrevoked and its window must cover `request_time`. Outside `@cortexkit`,
/// only a key with no `valid_until` has status authority; a root-certified
/// `@cortexkit` key with a finite certificate holds it within that window.
pub fn apply_status_request(
    path: &RequestPath,
    text: &str,
    pk: &str,
    sig: &str,
    held: &VersionStatus,
    keys: &[ScopeKey],
    request_time: &str,
) -> Result<NextStatus, Refusal> {
    let s = shape(
        text,
        "ck-status-request/v1",
        &[
            "schema",
            "action",
            "name",
            "version",
            "archive_sha256",
            "reason",
            "after_sequence",
        ],
        &[],
        INVALID,
    )?;
    let action = string(&s, "action")?;
    if action != "withdraw" && action != "unwithdraw" {
        return Err(invalid("action"));
    }
    if !names::canonical(string(&s, "name")?) {
        return Err(invalid("name"));
    }
    if string(&s, "version")?
        .parse::<crate::semver::Version>()
        .is_err()
    {
        return Err(invalid("version"));
    }
    key(&s, "archive_sha256")?;
    if !s["reason"].as_str().is_some_and(|s| !s.is_empty())
        && !(s["reason"].is_null() && action == "unwithdraw")
    {
        return Err(invalid("reason"));
    }
    positive(&s["after_sequence"]).ok_or_else(|| invalid("after_sequence"))?;
    for (f, v) in [
        (
            "action",
            serde_json::to_value(path.action).map_err(|_| invalid("action"))?,
        ),
        ("name", Value::String(path.name.clone())),
        ("version", Value::String(path.version.clone())),
    ] {
        if s[f] != v {
            return Err(Refusal::field(RefusalCode::RecordMismatch, f));
        }
    }
    if !verify_signature(pk, "ck-status-request/v1", &canonical(&s)?, sig) {
        return Err(Refusal::new(RefusalCode::SignatureInvalid));
    }
    let key = keys
        .iter()
        .find(|k| k.public_key == pk)
        .ok_or_else(|| Refusal::new(RefusalCode::KeyUnknown))?;
    if key.revocation.is_some() {
        return Err(Refusal::new(RefusalCode::KeyRevoked));
    }
    let cortexkit = path.name.starts_with("@cortexkit/");
    if !key.covers(request_time) || (!cortexkit && key.valid_until.is_some()) {
        return Err(Refusal::new(RefusalCode::KeyNotValid));
    }
    if s["archive_sha256"] != held.archive_sha256 {
        return Err(Refusal::field(
            RefusalCode::RecordMismatch,
            "archive_sha256",
        ));
    }
    if positive(&s["after_sequence"]) != Some(held.sequence) {
        return Err(Refusal::new(RefusalCode::StatusSequenceConflict));
    }
    if (action == "withdraw" && held.state != State::Available)
        || (action == "unwithdraw" && held.state != State::Withdrawn)
    {
        return Err(Refusal::new(RefusalCode::ActionNotAllowed));
    }
    let sequence = held
        .sequence
        .checked_add(1)
        .filter(|n| *n <= crate::MAX_SAFE_INTEGER)
        .ok_or_else(|| invalid("after_sequence"))?;
    Ok(NextStatus {
        sequence,
        state: if action == "withdraw" {
            State::Withdrawn
        } else {
            State::Available
        },
    })
}
