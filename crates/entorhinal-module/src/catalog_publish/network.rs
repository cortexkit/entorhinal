//! Registry writes use the read client's admission, TLS, redirect and response limits.
use super::*;
use crate::catalog_publish::{Publication, PublishReply, Signed, StatusReply};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use std::borrow::Cow;

/// Publish refusals whose code is passed on even without a usable message.
const PUBLISH_REFUSALS: &[&str] = &[
    "version_exists",
    "scope_unknown",
    "signature_invalid",
    "key_unknown",
    "key_revoked",
    "key_not_valid",
    "archive_too_large",
    "manifest_too_large",
    "record_invalid",
    "name_invalid",
    "name_not_canonical",
    "name_kind_mismatch",
    "record_mismatch",
    "archive_invalid",
    "manifest_invalid",
    "role_contract_unknown",
    "role_capability_refused",
    "files_mismatch",
    "flow_id_mismatch",
    "flow_version_not_increasing",
    "id_bound",
    "storage_limit",
    "rate_limited",
];

/// Withdraw and unwithdraw refusals whose code is passed on even without a
/// usable message.
const STATUS_REFUSALS: &[&str] = &[
    "statement_invalid",
    "record_mismatch",
    "signature_invalid",
    "key_unknown",
    "key_revoked",
    "key_not_valid",
    "status_sequence_conflict",
    "action_not_allowed",
    "rate_limited",
];

impl RegistryClient {
    /// Read a package's versions document, or `None` if the registry has no
    /// such package. The reply is untrusted apart from naming `name`: the
    /// caller authenticates every signed record it uses.
    pub(crate) async fn package_versions(
        &self,
        name: &str,
    ) -> Result<Option<serde_json::Value>, NetworkError> {
        let mapped = entorhinal_catalog::names::map_name(name)
            .map_err(|e| NetworkError::new(e.code.as_str(), "invalid package name"))?;
        let bytes = match self
            .fetch_json(&format!("v1/packages/{}/{}", mapped.scope, mapped.name))
            .await
        {
            Ok(bytes) => bytes,
            Err(NetworkError::Failed(e))
                if e.code.as_ref() == "registry_http_error"
                    && e.message == format!("HTTP {}", reqwest::StatusCode::NOT_FOUND) =>
            {
                return Ok(None);
            }
            Err(e) => return Err(e),
        };
        std::str::from_utf8(&bytes)
            .ok()
            .and_then(|text| entorhinal_catalog::jcs::parse_signed(text).ok())
            .filter(|reply| {
                reply["name"] == name
                    && reply["versions"]
                        .as_array()
                        .is_some_and(|all| all.iter().all(|v| v["version"].is_string()))
            })
            .map(Some)
            .ok_or_else(|| NetworkError::new("invalid_reply", "malformed package versions reply"))
    }

    pub(crate) async fn publish_name_exists(&self, name: &str) -> Option<bool> {
        let versions = self.package_versions(name).await.ok()?;
        Some(versions.is_some_and(|reply| {
            reply["versions"]
                .as_array()
                .is_some_and(|all| !all.is_empty())
        }))
    }

    /// Send one signed withdraw or unwithdraw request. `action` is the last
    /// segment of the registry path. The returned status is not authenticated.
    pub(crate) async fn change_status(
        &self,
        name: &str,
        version: &str,
        action: &str,
        body: &[u8],
    ) -> Result<StatusReply, NetworkError> {
        tokio::time::timeout(
            self.limits.json_timeout,
            self.post_status(name, version, action, body),
        )
        .await
        .map_err(|_| NetworkError::new("registry_timeout", "request timed out"))?
    }

    async fn post_status(
        &self,
        name: &str,
        version: &str,
        action: &str,
        body: &[u8],
    ) -> Result<StatusReply, NetworkError> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Reply {
            status: StatusReply,
        }
        let mut url = self.version_url(name, version, Some(action))?;
        for _ in 0..=10 {
            let response = self
                .client
                .post(url.clone())
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body.to_vec())
                .send()
                .await
                .map_err(transport)?;
            let status = response.status();
            if status.is_redirection() {
                url = self.write_redirect(&url, &response, action)?;
                continue;
            }
            let retry = retry_after(
                response.headers().get(reqwest::header::RETRY_AFTER),
                (self.clock)(),
            );
            let bytes =
                Self::read_reply(response, self.limits.json_bytes, "json_too_large").await?;
            if status != reqwest::StatusCode::OK {
                return Err(write_refusal(
                    status,
                    &bytes,
                    retry,
                    Unavailable::Status,
                    STATUS_REFUSALS,
                ));
            }
            return std::str::from_utf8(&bytes)
                .ok()
                .and_then(|text| entorhinal_catalog::jcs::parse_signed(text).ok())
                .and_then(|value| serde_json::from_value::<Reply>(value).ok())
                .map(|reply| reply.status)
                .ok_or_else(|| NetworkError::new("invalid_reply", "malformed registry reply"));
        }
        Err(NetworkError::new(
            "registry_redirect_limit",
            format!("too many {action} redirects"),
        ))
    }

    /// The admitted URL of a package version, or of an action on it.
    fn version_url(
        &self,
        name: &str,
        version: &str,
        action: Option<&str>,
    ) -> Result<Url, NetworkError> {
        let mapped = entorhinal_catalog::names::map_name(name)
            .map_err(|e| NetworkError::new(e.code.as_str(), "invalid package name"))?;
        let mut base = self.registry.clone();
        base.set_path(&format!("{}/", base.path().trim_end_matches('/')));
        let mut path = format!("v1/packages/{}/{}/{version}", mapped.scope, mapped.name);
        if let Some(action) = action {
            path.push('/');
            path.push_str(action);
        }
        let url = base
            .join(&path)
            .map_err(|e| NetworkError::new("registry_url_invalid", e.to_string()))?;
        self.admit(&url)?;
        Ok(url)
    }

    /// Where to resend a signed write. Only a redirect that keeps the method
    /// and stays on the registry's own origin may receive it.
    fn write_redirect(
        &self,
        url: &Url,
        response: &reqwest::Response,
        action: &str,
    ) -> Result<Url, NetworkError> {
        if !matches!(response.status().as_u16(), 307 | 308) {
            return Err(NetworkError::new(
                "registry_redirect_invalid",
                format!("{action} requires a method-preserving redirect"),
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
                format!("{action} redirect leaves registry origin"),
            ));
        }
        self.admit(&next)?;
        Ok(next)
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
        let mut url = self.version_url(&signed.record.name, &signed.record.version, None)?;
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
                url = self.write_redirect(&url, &response, "publish")?;
                continue;
            }
            let retry = retry_after(
                response.headers().get(reqwest::header::RETRY_AFTER),
                (self.clock)(),
            );
            let bytes =
                Self::read_reply(response, self.limits.json_bytes, "json_too_large").await?;
            if !matches!(status.as_u16(), 200 | 201) {
                if status.as_u16() == 400
                    && serde_json::from_slice::<serde_json::Value>(&bytes)
                        .is_ok_and(|v| v["error"] == "name_kind_mismatch")
                {
                    return Err(NetworkError::Failed(crate::catalog_blob::CatalogError {
                        code: Cow::Borrowed("name_kind_mismatch"),
                        message: "package name does not start with its kind prefix".into(),
                        detail: Some(serde_json::json!({"field": "name"})),
                    }));
                }
                return Err(write_refusal(
                    status,
                    &bytes,
                    retry,
                    Unavailable::Publish,
                    PUBLISH_REFUSALS,
                ));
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

/// Decode a refused registry write. `unavailable` is the only 503 refusal the
/// endpoint defines, and `known` lists the codes its contract names.
fn write_refusal(
    status: reqwest::StatusCode,
    bytes: &[u8],
    retry_after: RetryAfter,
    unavailable: Unavailable,
    known: &[&'static str],
) -> NetworkError {
    let value = serde_json::from_slice::<serde_json::Value>(bytes).ok();
    let error = value.as_ref().and_then(|v| v.get("error"));
    let code = error.and_then(|e| e.get("code")).and_then(|c| c.as_str());
    if status == reqwest::StatusCode::SERVICE_UNAVAILABLE && code == Some(unavailable.code()) {
        return NetworkError::Retryable {
            unavailable,
            retry_after,
        };
    }
    let code = code.and_then(|code| {
        match known.iter().find(|known| **known == code) {
            Some(known) => Some(Cow::Borrowed(*known)),
            // New refusal codes arrive with amendments. Pass through a
            // bounded snake_case token with a plain message; a present
            // detail must be a small plain-text object.
            None if is_passthrough_code(code)
                && is_passthrough_message(error.and_then(|e| e.get("message")))
                && is_passthrough_detail(error.and_then(|e| e.get("detail"))) =>
            {
                Some(Cow::Owned(code.to_owned()))
            }
            None => None,
        }
    });
    let too_many_requests = status == reqwest::StatusCode::TOO_MANY_REQUESTS;
    let (code, error) = match code {
        Some(code) => (code, error),
        // A proxy can rate-limit a write without sending a registry error body.
        None if too_many_requests => (Cow::Borrowed("rate_limited"), None),
        None => return NetworkError::new("registry_http_error", format!("HTTP {status}")),
    };
    // Keep the registry's message and detail so the operator sees
    // the same code and field the server refused with.
    let message = error
        .and_then(|e| e.get("message"))
        .and_then(|m| m.as_str())
        .map(str::to_string)
        .unwrap_or_else(|| format!("HTTP {status}"));
    let mut detail = error
        .and_then(|e| e.get("detail"))
        .cloned()
        .filter(|d| !d.is_null());
    if (too_many_requests || code == "rate_limited")
        && matches!(
            retry_after.source,
            RetryAfterSource::DeltaSeconds | RetryAfterSource::HttpDate
        )
    {
        let detail = detail.get_or_insert_with(|| serde_json::json!({}));
        if let serde_json::Value::Object(map) = detail {
            map.entry("retry_after_seconds")
                .or_insert_with(|| retry_after.delay.as_secs().into());
        }
    }
    NetworkError::Failed(crate::catalog_blob::CatalogError {
        code,
        message,
        detail,
    })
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

#[test]
fn write_refusal_merges_retry_after_into_rate_limit_detail() {
    use reqwest::StatusCode;
    use serde_json::json;

    let decode = |status, body: &serde_json::Value, source| {
        write_refusal(
            status,
            &serde_json::to_vec(body).unwrap(),
            RetryAfter {
                delay: Duration::from_secs(45),
                source,
            },
            Unavailable::Publish,
            PUBLISH_REFUSALS,
        )
    };
    let body = json!({"error":{"code":"rate_limited", "detail":{"field":"archive"}}});
    let error = decode(StatusCode::FORBIDDEN, &body, RetryAfterSource::HttpDate);
    assert_eq!(error.code(), "rate_limited");
    assert_eq!(
        error.detail(),
        Some(&json!({"field":"archive", "retry_after_seconds":45}))
    );

    let mut body = body;
    body["error"]["detail"]["retry_after_seconds"] = json!(12);
    let error = decode(
        StatusCode::TOO_MANY_REQUESTS,
        &body,
        RetryAfterSource::DeltaSeconds,
    );
    assert_eq!(error.detail(), Some(&body["error"]["detail"]));

    body["error"]["detail"] = json!({"field":"archive"});
    let error = decode(
        StatusCode::TOO_MANY_REQUESTS,
        &body,
        RetryAfterSource::DefaultInvalid,
    );
    assert_eq!(error.detail(), Some(&body["error"]["detail"]));
}
