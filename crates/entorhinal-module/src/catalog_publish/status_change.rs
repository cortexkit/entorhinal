//! Withdraw a published package version, or restore a withdrawn one.
//!
//! The registry applies a request only at the exact status sequence it names,
//! so the current status is authenticated before the operator is asked, and the
//! request signs that status's sequence and archive digest.
use super::*;
use catalog::{
    statements::{Action, StatusRequest},
    status::{apply_status, HeldStatus, Pin, State, StatusKey},
};
use entorhinal_core::prompt_text::{escape_prefix, escape_untrusted, is_invisible};

const DOMAIN: &str = "ck-status-request/v1";
const REASON_MAX_CHARS: usize = 500;
const SUMMARY_MAX_CHARS: usize = 200;
const ELLIPSIS: &str = "...";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    package: String,
    version: String,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    registry: Option<String>,
}

#[derive(Serialize)]
struct Reply {
    name: String,
    version: String,
    registry: String,
    action: Action,
    state: State,
    sequence: u64,
    archive_sha256: String,
    reason: Option<String>,
    status: StatusReply,
}

fn action_for(method: &str) -> Action {
    if method == WITHDRAW {
        Action::Withdraw
    } else {
        Action::Unwithdraw
    }
}

/// The action's spelling in the registry path, the statement and our reply.
fn action_name(action: Action) -> &'static str {
    match action {
        Action::Withdraw => "withdraw",
        Action::Unwithdraw => "unwithdraw",
    }
}

fn invalid(field: &str, message: impl Into<String>) -> HandlerError {
    HandlerError {
        code: "invalid_params".into(),
        message: message.into(),
        detail: Some(json!({"field": field})),
    }
}

impl Request {
    /// Check every field that needs neither the store nor the registry, and
    /// return the package's `@scope`.
    fn validate(&self, action: Action) -> Result<&str, HandlerError> {
        let scope = catalog::names::map_name(&self.package)
            .ok()
            .filter(|name| name.canonical == self.package)
            .and_then(|_| self.package.split_once('/'))
            .map(|(scope, _)| scope)
            .ok_or_else(|| {
                invalid(
                    "package",
                    "package must be a canonical name such as @scope/name",
                )
            })?;
        if self.version.len() > catalog::record::PACKAGE_VERSION_MAX_BYTES
            || self.version.parse::<catalog::semver::Version>().is_err()
        {
            return Err(invalid(
                "version",
                format!(
                    "version must be an exact semantic version of at most {} bytes",
                    catalog::record::PACKAGE_VERSION_MAX_BYTES
                ),
            ));
        }
        match &self.reason {
            Some(reason) => {
                if reason.trim().is_empty() {
                    return Err(invalid("reason", "reason must not be empty"));
                }
                if reason.chars().count() > REASON_MAX_CHARS {
                    return Err(invalid(
                        "reason",
                        format!("reason must be at most {REASON_MAX_CHARS} characters"),
                    ));
                }
                if reason.chars().any(is_invisible) {
                    return Err(invalid(
                        "reason",
                        "reason must be one line of plain text without control or text-direction characters",
                    ));
                }
            }
            None if action == Action::Withdraw => {
                return Err(invalid("reason", "withdraw needs a reason"));
            }
            None => {}
        }
        Ok(scope)
    }
}

/// The registry's host, with its port when that isn't the HTTPS default.
fn registry_host(registry: &str) -> Result<String, HandlerError> {
    let url = crate::catalog_network::registry_url(registry)?;
    let host = url.host_str().unwrap_or_default();
    Ok(match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    })
}

/// The confirmation text. The package, version and registry always appear in
/// full; only the reason is shortened to fit.
pub(super) fn summary(
    action: Action,
    package: &str,
    version: &str,
    host: &str,
    reason: Option<&str>,
) -> Result<String, HandlerError> {
    let verb = match action {
        Action::Withdraw => "Withdraw",
        Action::Unwithdraw => "Restore",
    };
    let mut text = format!(
        "{verb} {}@{} on {}",
        escape_untrusted(package),
        escape_untrusted(version),
        escape_untrusted(host)
    );
    let too_long = || {
        error(
            "invalid_params",
            format!("confirmation summary exceeds {SUMMARY_MAX_CHARS} characters"),
        )
    };
    if let Some(reason) = reason {
        text.push_str(": ");
        let room = SUMMARY_MAX_CHARS
            .checked_sub(text.chars().count())
            .ok_or_else(too_long)?;
        let shown = escape_untrusted(reason);
        if shown.chars().count() <= room {
            text.push_str(&shown);
        } else {
            let room = room.checked_sub(ELLIPSIS.len()).ok_or_else(too_long)?;
            text.push_str(&escape_prefix(reason, room));
            text.push_str(ELLIPSIS);
        }
    }
    if text.chars().count() > SUMMARY_MAX_CHARS {
        return Err(too_long());
    }
    Ok(text)
}

pub(super) fn select_registry(
    requested: Option<&str>,
    registries: &[entorhinal_core::catalog::CatalogRegistry],
) -> Result<String, HandlerError> {
    match (requested, registries) {
        (Some(url), _) => Ok(url.to_owned()),
        (None, [only]) => Ok(only.url.clone()),
        (None, []) => Err(error(
            "registry_not_allowlisted",
            "no catalog registry is configured",
        )),
        (None, _) => Err(invalid(
            "registry",
            "multiple registries are configured; pass --registry <url>",
        )),
    }
}

fn network_error(e: crate::catalog_network::NetworkError) -> HandlerError {
    use crate::catalog_network::NetworkError;
    let message = match &e {
        NetworkError::Failed(error) => error.message.clone(),
        NetworkError::Retryable { retry_after, .. } => format!(
            "{e}: nothing changed; retry after {} seconds",
            retry_after.delay.as_secs()
        ),
        NetworkError::FeedAfterUnavailable => e.to_string(),
    };
    HandlerError {
        code: e.code().into(),
        message,
        detail: e.detail().cloned(),
    }
}

/// The request was sent, but no trustworthy reply says whether it applied.
fn outcome_unknown(action: Action, code: &str, cause: impl std::fmt::Display) -> HandlerError {
    error(
        code,
        format!(
            "{} outcome unknown: {cause}; repeat the command to check the current status",
            action_name(action)
        ),
    )
}

fn canonical_status(record: &impl Serialize) -> Result<String, HandlerError> {
    catalog::jcs::to_string(&serde_json::to_value(record).map_err(storage)?)
        .map_err(|e| error("invalid_reply", e.to_string()))
}

/// Find and authenticate the version's current status in a versions reply.
fn current_status(
    reply: &Value,
    package: &str,
    version: &str,
    keys: &[StatusKey],
) -> Result<(HeldStatus, Pin), HandlerError> {
    let entry = reply["versions"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|entry| entry["version"] == version)
        .ok_or_else(|| {
            error(
                "not_found",
                format!("the registry has no version {version} of {package}"),
            )
        })?;
    let status = &entry["status"];
    let malformed = || {
        error(
            "invalid_reply",
            format!("the registry reply has no signed status for {package}@{version}"),
        )
    };
    let signature = status["signature"].as_str().ok_or_else(malformed)?;
    let pin = Pin {
        name: package.into(),
        version: version.into(),
        archive_sha256: status["record"]["archive_sha256"]
            .as_str()
            .ok_or_else(malformed)?
            .into(),
    };
    let canonical = canonical_status(&status["record"])?;
    let applied = apply_status(None, &canonical, signature, keys, &pin).map_err(|e| {
        error(
            e.code.as_str(),
            format!("unauthenticated status for {package}@{version}: {e}"),
        )
    })?;
    Ok((applied.held, pin))
}

fn check_transition(
    action: Action,
    state: State,
    package: &str,
    version: &str,
) -> Result<(), HandlerError> {
    let message = match (action, state) {
        (Action::Withdraw, State::Available) | (Action::Unwithdraw, State::Withdrawn) => {
            return Ok(())
        }
        (Action::Withdraw, State::Withdrawn) => {
            format!("{package}@{version} is already withdrawn")
        }
        (Action::Unwithdraw, State::Available) => {
            format!("{package}@{version} is already available; it isn't withdrawn")
        }
        (Action::Withdraw, State::Revoked) => {
            format!("{package}@{version} isn't available; it is revoked")
        }
        (Action::Withdraw, State::Tombstoned) => {
            format!("{package}@{version} isn't available; it is tombstoned")
        }
        (Action::Unwithdraw, State::Revoked) => {
            format!("{package}@{version} isn't withdrawn; it is revoked")
        }
        (Action::Unwithdraw, State::Tombstoned) => {
            format!("{package}@{version} isn't withdrawn; it is tombstoned")
        }
    };
    Err(error("action_not_allowed", message))
}

/// Sign the request in the vault and return the exact body to post.
async fn sign(
    vault: &SigningVault<'_>,
    statement: &StatusRequest,
) -> Result<Vec<u8>, HandlerError> {
    let read;
    let public = match &vault.public {
        Some(public) => public,
        None => {
            read = vault.read_public_key().await?;
            &read
        }
    };
    check_public_key(public)?;
    let statement = serde_json::to_value(statement).map_err(storage)?;
    let canonical = catalog::jcs::to_string(&statement)
        .map_err(|e| error("statement_invalid", e.to_string()))?;
    let signature = vault
        .resolver
        .sign(
            vault.credential.id(),
            &catalog::signing_input(DOMAIN, &canonical),
        )
        .await
        .map_err(|e| vault_error(vault.credential, e))?;
    if signature.key_id != public.key_id
        || !catalog::verify_signature(
            &public.public_key_hex,
            DOMAIN,
            &canonical,
            &signature.signature_hex,
        )
    {
        return Err(error(
            "signature_invalid",
            "vault signature or key does not match the status request",
        ));
    }
    serde_json::to_vec(&json!({
        "statement": statement,
        "public_key": public.public_key_hex,
        "signature": signature.signature_hex,
    }))
    .map_err(storage)
}

impl ProjectsHandler {
    /// Serve `catalog.withdraw` and `catalog.unwithdraw`.
    pub(crate) async fn catalog_change_status(
        &self,
        method: &str,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit(method, key)?;
        let action = action_for(method);
        let deadline = received + APPROVAL_BUDGET;
        let request: Request = serde_json::from_value(params).map_err(crate::invalid_params)?;
        let credential = SigningCredential::for_scope(request.validate(action)?)?;
        let store = self.with_store(|s| Ok(s.clone()))?;
        let registries = crate::catalog_sql::until(
            deadline,
            "catalog status change preparation",
            self.catalog_sql
                .tracked(move || Ok(store.catalog_registries()?)),
        )
        .await?;
        let registry = select_registry(request.registry.as_deref(), &registries)?;
        let destination = self.catalog_publish.destination(&registry, &registries)?;
        let summary = summary(
            action,
            &request.package,
            &request.version,
            &registry_host(&destination.registry)?,
            request.reason.as_deref(),
        )?;

        let (mut guard, _serial) = self.publish_slot(key, deadline).await?;
        let versions = authorization_step(
            &mut guard,
            deadline,
            destination.client.package_versions(&request.package),
        )
        .await?
        .map_err(network_error)?
        .ok_or_else(|| {
            error(
                "not_found",
                format!("the registry has no package {}", request.package),
            )
        })?;
        let (held, pin) = current_status(
            &versions,
            &request.package,
            &request.version,
            &destination.keys,
        )?;
        check_transition(
            action,
            held.record().state,
            &request.package,
            &request.version,
        )?;
        let vault = authorization_step(
            &mut guard,
            deadline,
            self.catalog_publish.scoped_signing_vault(&credential),
        )
        .await??;
        authorization_step(
            &mut guard,
            deadline,
            self.operator_confirmer.confirm_operator(&summary, key),
        )
        .await??;
        let statement = StatusRequest {
            schema: DOMAIN.into(),
            action,
            name: request.package.clone(),
            version: request.version.clone(),
            archive_sha256: pin.archive_sha256.clone(),
            reason: request.reason.clone(),
            after_sequence: held.record().sequence,
        };
        let body = authorization_step(&mut guard, deadline, async {
            let vault = match vault {
                Some(vault) => vault,
                None => self.catalog_publish.signing_vault(&credential).await?,
            };
            sign(&vault, &statement).await
        })
        .await??;
        let reply = destination
            .change_status(&statement, &body, &held, &pin)
            .await?;
        crate::encode_result(reply)
    }
}

impl Destination {
    async fn change_status(
        &self,
        statement: &StatusRequest,
        body: &[u8],
        held: &HeldStatus,
        pin: &Pin,
    ) -> Result<Reply, HandlerError> {
        let action = statement.action;
        let status = self
            .client
            .change_status(
                &statement.name,
                &statement.version,
                action_name(action),
                body,
            )
            .await
            .map_err(|e| {
                let e = network_error(e);
                // These codes can follow a request the registry applied.
                match e.code.as_str() {
                    "registry_transport" | "registry_timeout" | "json_too_large"
                    | "invalid_reply" => outcome_unknown(action, &e.code, &e.message),
                    _ => e,
                }
            })?;
        let canonical = canonical_status(&status.record)?;
        let applied = apply_status(Some(held), &canonical, &status.signature, &self.keys, pin)
            .map_err(|e| {
                outcome_unknown(
                    action,
                    e.code.as_str(),
                    format!("unauthenticated registry status: {e}"),
                )
            })?;
        let record = applied.held.record();
        let expected = match action {
            Action::Withdraw => State::Withdrawn,
            Action::Unwithdraw => State::Available,
        };
        if record.state != expected
            || Some(record.sequence) != held.record().sequence.checked_add(1)
        {
            return Err(outcome_unknown(
                action,
                "invalid_reply",
                "the registry's status is not the next step of this request",
            ));
        }
        Ok(Reply {
            name: statement.name.clone(),
            version: statement.version.clone(),
            registry: self.registry.clone(),
            action,
            state: record.state,
            sequence: record.sequence,
            archive_sha256: statement.archive_sha256.clone(),
            reason: statement.reason.clone(),
            status,
        })
    }
}
