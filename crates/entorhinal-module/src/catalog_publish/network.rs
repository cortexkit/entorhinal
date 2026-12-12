//! Publish uses the read client's admission, TLS, redirect and response limits.
use super::*;
use crate::catalog_publish::{Publication, PublishReply, Signed};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use std::borrow::Cow;

impl RegistryClient {
    pub(crate) async fn publish_name_exists(&self, name: &str) -> Option<bool> {
        let mapped = entorhinal_catalog::names::map_name(name).ok()?;
        let bytes = match self
            .fetch_json(&format!("v1/packages/{}/{}", mapped.scope, mapped.name))
            .await
        {
            Ok(bytes) => bytes,
            Err(NetworkError::Failed(e))
                if e.code.as_ref() == "registry_http_error"
                    && e.message == format!("HTTP {}", reqwest::StatusCode::NOT_FOUND) =>
            {
                return Some(false);
            }
            Err(_) => return None,
        };
        let reply =
            entorhinal_catalog::jcs::parse_signed(std::str::from_utf8(&bytes).ok()?).ok()?;
        let versions = reply.get("versions")?.as_array()?;
        (reply["name"] == name && versions.iter().all(|v| v["version"].is_string()))
            .then_some(!versions.is_empty())
    }

    pub(crate) async fn publish(
        &self,
        signed: &Signed,
        archive: &[u8],
    ) -> Result<(PublishReply, Publication), NetworkError> {
        tokio::time::timeout(self.limits.archive_timeout, self.upload(signed, archive))
            .await
            .map_err(|_| {
                NetworkError::new(
                    "registry_timeout",
                    "publish outcome unknown: request timed out",
                )
            })?
    }

    async fn upload(
        &self,
        signed: &Signed,
        archive: &[u8],
    ) -> Result<(PublishReply, Publication), NetworkError> {
        let mapped = entorhinal_catalog::names::map_name(&signed.record.name)
            .map_err(|e| NetworkError::new(e.code.as_str(), "invalid publish name"))?;
        let mut base = self.registry.clone();
        base.set_path(&format!("{}/", base.path().trim_end_matches('/')));
        let mut url = base
            .join(&format!(
                "v1/packages/{}/{}/{}",
                mapped.scope, mapped.name, signed.record.version
            ))
            .map_err(|e| NetworkError::new("registry_url_invalid", e.to_string()))?;
        self.admit(&url)?;
        for _ in 0..=10 {
            let response = self
                .client
                .put(url.clone())
                .header(reqwest::header::CONTENT_TYPE, "application/x-tar")
                .header(
                    "CK-Record",
                    URL_SAFE_NO_PAD.encode(signed.canonical.as_bytes()),
                )
                .header("CK-Signature", &signed.signature)
                .body(archive.to_vec())
                .send()
                .await
                .map_err(transport)?;
            let status = response.status();
            if status.is_redirection() {
                // Only method-preserving redirects may resend an authorized package.
                if !matches!(status.as_u16(), 307 | 308) {
                    return Err(NetworkError::new(
                        "registry_redirect_invalid",
                        "publish requires a method-preserving redirect",
                    ));
                }
                let location = response
                    .headers()
                    .get(reqwest::header::LOCATION)
                    .and_then(|v| v.to_str().ok())
                    .ok_or_else(|| {
                        NetworkError::new("registry_redirect_invalid", "redirect lacks Location")
                    })?;
                let next = url
                    .join(location)
                    .map_err(|e| NetworkError::new("registry_redirect_invalid", e.to_string()))?;
                if next.origin() != self.registry.origin() {
                    return Err(NetworkError::new(
                        "registry_not_allowlisted",
                        "publish redirect leaves registry origin",
                    ));
                }
                self.admit(&next)?;
                url = next;
                continue;
            }
            let retry = retry_after(
                response.headers().get(reqwest::header::RETRY_AFTER),
                (self.clock)(),
            );
            let bytes =
                Self::read_reply(response, self.limits.json_bytes, "json_too_large").await?;
            if !matches!(status.as_u16(), 200 | 201) {
                let value = serde_json::from_slice::<serde_json::Value>(&bytes).ok();
                let error = value.as_ref().and_then(|v| v.get("error"));
                if status.as_u16() == 400
                    && error.and_then(|e| e.as_str()) == Some("name_kind_mismatch")
                {
                    return Err(NetworkError::Failed(crate::catalog_blob::CatalogError {
                        code: Cow::Borrowed("name_kind_mismatch"),
                        message: "package name does not start with its kind prefix".into(),
                        detail: Some(serde_json::json!({"field": "name"})),
                    }));
                }
                let code = error.and_then(|e| e.get("code")).and_then(|c| c.as_str());
                if status.as_u16() == 503 && code == Some("publish_unavailable") {
                    return Err(NetworkError::Retryable {
                        unavailable: Unavailable::Publish,
                        retry_after: retry,
                    });
                }
                let code: Cow<'static, str> = match code {
                    Some("version_exists") => Cow::Borrowed("version_exists"),
                    Some("scope_unknown") => Cow::Borrowed("scope_unknown"),
                    Some("signature_invalid") => Cow::Borrowed("signature_invalid"),
                    Some("key_unknown") => Cow::Borrowed("key_unknown"),
                    Some("key_revoked") => Cow::Borrowed("key_revoked"),
                    Some("key_not_valid") => Cow::Borrowed("key_not_valid"),
                    Some("archive_too_large") => Cow::Borrowed("archive_too_large"),
                    Some("manifest_too_large") => Cow::Borrowed("manifest_too_large"),
                    Some("record_invalid") => Cow::Borrowed("record_invalid"),
                    Some("name_invalid") => Cow::Borrowed("name_invalid"),
                    Some("name_not_canonical") => Cow::Borrowed("name_not_canonical"),
                    Some("name_kind_mismatch") => Cow::Borrowed("name_kind_mismatch"),
                    Some("record_mismatch") => Cow::Borrowed("record_mismatch"),
                    Some("archive_invalid") => Cow::Borrowed("archive_invalid"),
                    Some("manifest_invalid") => Cow::Borrowed("manifest_invalid"),
                    Some("role_contract_unknown") => Cow::Borrowed("role_contract_unknown"),
                    Some("role_capability_refused") => Cow::Borrowed("role_capability_refused"),
                    Some("files_mismatch") => Cow::Borrowed("files_mismatch"),
                    Some("flow_id_mismatch") => Cow::Borrowed("flow_id_mismatch"),
                    Some("flow_version_not_increasing") => {
                        Cow::Borrowed("flow_version_not_increasing")
                    }
                    Some("id_bound") => Cow::Borrowed("id_bound"),
                    Some("storage_limit") => Cow::Borrowed("storage_limit"),
                    Some("rate_limited") => Cow::Borrowed("rate_limited"),
                    Some(other) => {
                        // New refusal codes arrive with amendments. Pass through a
                        // bounded snake_case token with a plain message; a present
                        // detail must be a small plain-text object.
                        if is_passthrough_code(other)
                            && is_passthrough_message(error.and_then(|e| e.get("message")))
                            && is_passthrough_detail(error.and_then(|e| e.get("detail")))
                        {
                            Cow::Owned(other.to_owned())
                        } else {
                            return Err(NetworkError::new(
                                "registry_http_error",
                                format!("HTTP {status}"),
                            ));
                        }
                    }
                    _ => {
                        return Err(NetworkError::new(
                            "registry_http_error",
                            format!("HTTP {status}"),
                        ));
                    }
                };
                // Keep the registry's message and detail so the operator sees
                // the same code and field the server refused with.
                let message = error
                    .and_then(|e| e.get("message"))
                    .and_then(|m| m.as_str())
                    .map(str::to_string)
                    .unwrap_or_else(|| format!("HTTP {status}"));
                let detail = error
                    .and_then(|e| e.get("detail"))
                    .cloned()
                    .filter(|d| !d.is_null());
                return Err(NetworkError::Failed(crate::catalog_blob::CatalogError {
                    code,
                    message,
                    detail,
                }));
            }
            let reply: PublishReply = serde_json::from_slice(&bytes).map_err(|_| {
                NetworkError::new(
                    "invalid_reply",
                    "publish outcome unknown: malformed registry reply",
                )
            })?;
            if !reply.matches(signed) {
                return Err(NetworkError::new(
                    "invalid_reply",
                    "publish outcome unknown: registry reply does not bind to request",
                ));
            }
            let publication = if status == reqwest::StatusCode::CREATED {
                Publication::Published
            } else {
                Publication::AlreadyPublished
            };
            return Ok((reply, publication));
        }
        Err(NetworkError::new(
            "registry_redirect_limit",
            "too many publish redirects",
        ))
    }
}

fn is_passthrough_code(code: &str) -> bool {
    // A bounded snake_case token the operator can match on.
    if code.is_empty() || code.len() > 64 {
        return false;
    }
    let mut bytes = code.bytes();
    if !matches!(bytes.next(), Some(b'a'..=b'z')) {
        return false;
    }
    bytes.all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'_'))
}

fn is_plain_text(value: &str, max_bytes: usize) -> bool {
    // Plain operator-facing text: no control characters to copy into logs.
    if value.is_empty() || value.len() > max_bytes {
        return false;
    }
    !value.chars().any(|c| c.is_control())
}

fn is_passthrough_message(value: Option<&serde_json::Value>) -> bool {
    value
        .and_then(|v| v.as_str())
        .is_some_and(|s| is_plain_text(s, 2048))
}

fn is_passthrough_detail(value: Option<&serde_json::Value>) -> bool {
    // Detail is optional: absent passes through with no detail. A present
    // detail must be a small object of plain-text strings, such as
    // `{"field": "kind", "kind": "skill"}`. Larger or richer shapes stay a
    // generic HTTP error so an oversized or malformed body cannot flow into
    // the operator message or the release outcome.
    let Some(detail) = value else {
        return true;
    };
    if detail.is_null() {
        return true;
    }
    let serde_json::Value::Object(map) = detail else {
        return false;
    };
    if map.is_empty() {
        return false;
    }
    for (key, item) in map {
        if !is_passthrough_code(key) {
            return false;
        }
        let Some(text) = item.as_str() else {
            return false;
        };
        if !is_plain_text(text, 1024) {
            return false;
        }
    }
    serde_json::to_vec(detail).is_ok_and(|bytes| bytes.len() < 4096)
}
