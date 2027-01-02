use std::sync::Arc;

use async_trait::async_trait;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use cortexkit_claustrum_client::{ClaustrumCredentialResolver, CredentialResolverError};
use entorhinal_catalog::MAX_SAFE_INTEGER;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use subc_client_rs::{CallOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};

use super::{HandlerError, SealedBody, VAULT_LIMIT};
use crate::log_client::TransportError;

/// A vault resolver for this module's own credentials (its signing keys), over
/// the shared `SubcConsumer` of `connector`.
///
/// That consumer authenticates the way every other outgoing connection of the
/// module does. Under a daemon that hands the module a registration channel,
/// the SDK binds it with a self-claim minted on that channel, so no launch
/// nonce is read. Use this rather than `ClaustrumCredentialResolver::new`: that
/// resolver opens its own connection and reads the launch nonce on its first
/// call. On Windows the daemon serves the nonce only for a short time after
/// spawn, and the process caches a failed read, so a first vault call made
/// minutes after start would leave every later vault call refused.
pub(crate) async fn module_resolver(
    connector: &crate::log_client::SubcConnector,
) -> Result<ClaustrumCredentialResolver, CredentialResolverError> {
    connector
        .consumer()
        .await
        .map(ClaustrumCredentialResolver::with_consumer)
        .map_err(|error| {
            CredentialResolverError::transport(format!(
                "could not connect to the daemon for vault calls: {error:?}"
            ))
        })
}

#[async_trait]
pub(crate) trait EpochVault: Send + Sync {
    fn control(&self) -> Option<&dyn EpochControl> {
        None
    }

    /// Seal with the epoch currently installed in the vault. Before persisting
    /// or sending the record, the hub writer must ensure the returned epoch
    /// matches the one authorized by the hub's epoch state.
    async fn seal(&self, aad: &[u8], plaintext: &[u8]) -> Result<SealedBody, HandlerError>;
    async fn open(&self, aad: &[u8], body: &SealedBody) -> Result<Vec<u8>, HandlerError>;
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PendingMint {
    pub epoch: u64,
    pub mint_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EpochStatus {
    pub current: Option<u64>,
    pub held: Vec<u64>,
    pub pending: Option<PendingMint>,
    pub sealing_blocked_by: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Minted {
    pub epoch: u64,
    pub mint_id: String,
    pub wraps: Vec<MintedWrap>,
}

impl Minted {
    pub(crate) fn mint(&self) -> PendingMint {
        PendingMint {
            epoch: self.epoch,
            mint_id: self.mint_id.clone(),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MintedWrap {
    pub member_id: String,
    pub wrap: Value,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Imported {
    pub epochs: Vec<u64>,
    pub already_held: bool,
}

#[async_trait]
pub(crate) trait EpochControl: Send + Sync {
    async fn status(&self) -> Result<EpochStatus, HandlerError>;
    async fn mint(&self, members: &[String], excluded: &[String]) -> Result<Minted, HandlerError>;
    async fn commit(&self, mint: &PendingMint) -> Result<(), HandlerError>;
    async fn discard(&self, mint: &PendingMint) -> Result<(), HandlerError>;
    async fn import(&self, wrap: &Value) -> Result<Imported, HandlerError>;
    async fn wrap_for(&self, member_id: &str) -> Result<Value, HandlerError>;
}

pub(crate) struct SubcEpochVault {
    call: Arc<dyn VaultCall>,
}

impl SubcEpochVault {
    pub(crate) fn new(consumer: Arc<SubcConsumer>) -> Self {
        Self { call: consumer }
    }

    #[cfg(test)]
    pub(super) fn with_call(call: Arc<dyn VaultCall>) -> Self {
        Self { call }
    }

    /// The key source a hub join uses, talking to the same vault route.
    pub(crate) fn join_keys(&self) -> super::join_keys::VaultJoinKeys {
        super::join_keys::VaultJoinKeys::new(self.call.clone())
    }

    async fn request<T: DeserializeOwned>(
        &self,
        method: &'static str,
        params: impl Serialize,
    ) -> Result<T, HandlerError> {
        let reply = self
            .call
            .send(method, encode_request(method, params)?)
            .await?;
        match decode_answer(&reply)? {
            Answer::Refused { code, .. } => Err(refused(&code)),
            Answer::Done(value) => Ok(value),
        }
    }

    async fn finish(
        &self,
        method: &'static str,
        state: &str,
        mint: &PendingMint,
    ) -> Result<(), HandlerError> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Finished {
            epoch: u64,
            state: String,
        }
        let done: Finished = self
            .request(
                method,
                json!({"epoch": mint.epoch, "mint_id": mint.mint_id}),
            )
            .await?;
        if done.epoch != mint.epoch || done.state != state {
            return Err(invalid_reply("vault finished a different fleet epoch"));
        }
        Ok(())
    }
}

#[async_trait]
impl crate::hub_restore::RestoreVault for SubcEpochVault {
    async fn fleets(&self) -> Result<crate::hub_restore::Fleets, HandlerError> {
        #[derive(Deserialize)]
        struct Listed {
            current: Option<String>,
            fleets: Vec<Named>,
        }
        #[derive(Deserialize)]
        struct Named {
            fleet: Option<String>,
        }

        let listed: Listed = self.request("fleet.list", json!({})).await?;
        let [current, rest @ ..] = listed.fleets.as_slice() else {
            return Err(invalid_reply("missing current fleet"));
        };
        if current.fleet != listed.current || rest.len() > 1 {
            return Err(invalid_reply("invalid fleet list"));
        }
        let held = rest.first().and_then(|entry| entry.fleet.clone());
        if listed
            .current
            .iter()
            .chain(held.iter())
            .any(|id| super::join_keys::check_fleet(id).is_err())
        {
            return Err(invalid_reply("invalid fleet name"));
        }
        Ok(crate::hub_restore::Fleets {
            current: listed.current,
            held,
        })
    }

    async fn begin(&self, expected: &str, key: &str) -> Result<(), HandlerError> {
        #[derive(Deserialize)]
        struct Begun {
            #[serde(rename = "begun")]
            _begun: bool,
        }

        let result: Result<Begun, _> = self
            .request(
                "fleet.begin",
                json!({"expected_fleet": expected, "request_key": key}),
            )
            .await;
        result.map(|_| ())
    }

    async fn drop_held(&self, fleet: &str) -> Result<(), HandlerError> {
        crate::hub_join::JoinKeys::drop(&self.join_keys(), fleet).await
    }

    async fn adopt(&self, fleet: &str) -> Result<(), HandlerError> {
        self.join_keys().adopt_for_restore(fleet).await
    }

    async fn discard_pending(&self, fleet: &str) -> Result<(), HandlerError> {
        if let Some(mint) = self.join_keys().epoch_status(fleet).await?.pending {
            // Discard only the exact pending mint; the vault rejects a stale
            // mint if the current fleet or its pending epoch has changed.
            self.discard(&mint).await?;
        }
        Ok(())
    }
}

#[async_trait]
impl EpochControl for SubcEpochVault {
    async fn status(&self) -> Result<EpochStatus, HandlerError> {
        self.request("fleet.epoch_status", json!({})).await
    }

    async fn mint(&self, members: &[String], excluded: &[String]) -> Result<Minted, HandlerError> {
        let params = if excluded.is_empty() {
            json!({"members": members})
        } else {
            json!({"members": members, "excluded": excluded})
        };
        self.request("fleet.epoch_mint", params).await
    }

    async fn commit(&self, mint: &PendingMint) -> Result<(), HandlerError> {
        self.finish("fleet.epoch_commit", "current", mint).await
    }

    async fn discard(&self, mint: &PendingMint) -> Result<(), HandlerError> {
        self.finish("fleet.epoch_discard", "discarded", mint).await
    }

    async fn import(&self, wrap: &Value) -> Result<Imported, HandlerError> {
        self.request("fleet.epoch_import", json!({"wrap": wrap}))
            .await
    }

    async fn wrap_for(&self, member_id: &str) -> Result<Value, HandlerError> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wrapped {
            wrap: Value,
        }
        let Wrapped { wrap } = self
            .request("fleet.epoch_wrap_for", json!({"member_id": member_id}))
            .await?;
        // Claustrum tags wraps with the string "ck-fleet-epoch-wrap/v1" and
        // `fleet.epoch_import` refuses wraps with missing or extra fields, so
        // pass `wrap` through unchanged only when its 5-field shape matches.
        let valid = wrap.as_object().is_some_and(|fields| {
            fields.len() == 5
                && wrap["v"] == "ck-fleet-epoch-wrap/v1"
                && ["ct", "enc", "from", "to"]
                    .iter()
                    .all(|field| wrap[*field].as_str().is_some_and(|s| !s.is_empty()))
        });
        if !valid {
            return Err(invalid_reply("invalid fleet join wrap"));
        }
        Ok(wrap)
    }
}

#[async_trait]
impl EpochVault for SubcEpochVault {
    fn control(&self) -> Option<&dyn EpochControl> {
        Some(self)
    }

    async fn seal(&self, aad: &[u8], plaintext: &[u8]) -> Result<SealedBody, HandlerError> {
        let body: SealedBody = self
            .request(
                "fleet.epoch_seal",
                SealParams {
                    aad: URL_SAFE_NO_PAD.encode(aad),
                    plaintext: URL_SAFE_NO_PAD.encode(plaintext),
                },
            )
            .await?;
        body.validate().map_err(invalid_reply)?;
        Ok(body)
    }

    async fn open(&self, aad: &[u8], body: &SealedBody) -> Result<Vec<u8>, HandlerError> {
        let opened: Opened = self
            .request(
                "fleet.epoch_open",
                OpenParams {
                    aad: URL_SAFE_NO_PAD.encode(aad),
                    ciphertext: &body.ciphertext,
                    epoch: body.epoch,
                    nonce: &body.nonce,
                },
            )
            .await?;
        let plaintext = URL_SAFE_NO_PAD
            .decode(opened.plaintext)
            .map_err(|_| invalid_reply("invalid fleet epoch plaintext encoding"))?;
        if plaintext.len() > VAULT_LIMIT {
            return Err(invalid_reply(
                "fleet epoch plaintext exceeds the size limit",
            ));
        }
        Ok(plaintext)
    }
}

#[async_trait]
pub(crate) trait VaultCall: Send + Sync {
    async fn send(&self, method: &'static str, request: Vec<u8>) -> Result<Vec<u8>, HandlerError>;
}

#[async_trait]
impl VaultCall for SubcConsumer {
    async fn send(&self, method: &'static str, request: Vec<u8>) -> Result<Vec<u8>, HandlerError> {
        const MODULE: &str = "claustrum";
        let target = RouteTarget::ManagementSurface {
            module_id: MODULE.into(),
        };
        // Default call options use the supervised launch identity, so the vault
        // sees reserved:entorhinal rather than an operator or session principal.
        self.call(
            target,
            BindIdentity::new(crate::MODULE_ID, "fleet-record"),
            request,
            CallOptions::default(),
        )
        .await
        .map_err(|error| {
            use crate::log_client::{service_call_error, warn_call_error};
            warn_call_error(MODULE, "management_surface", method, &error);
            route_error(service_call_error(error))
        })
    }
}

/// Map a failed vault call. While the vault is stopped, starting or being
/// replaced, the daemon refuses its route with one of the codes below. The hub
/// readers and writers retry `vault_unavailable`, but stop on codes they don't
/// know, so all of these are reported as the outage they are.
fn route_error(error: TransportError) -> HandlerError {
    match error {
        TransportError::Refusal { code, .. } => match code.as_str() {
            "unknown_module" | "module_timeout" | "target_unavailable" | "module_reloading"
            | "module_warming" => HandlerError::new(
                "vault_unavailable",
                format!("fleet epoch route unavailable: {code}"),
            ),
            code => refused(code),
        },
        _ => HandlerError::new("vault_unavailable", "fleet epoch route unavailable"),
    }
}

impl SealedBody {
    pub(super) fn validate(&self) -> Result<(), &'static str> {
        if self.epoch == 0 || self.epoch > MAX_SAFE_INTEGER {
            return Err("invalid fleet epoch number");
        }
        let mut nonce = [0u8; 24];
        if self.nonce.len() != 32 || URL_SAFE_NO_PAD.decode_slice(&self.nonce, &mut nonce) != Ok(24)
        {
            return Err("invalid fleet epoch nonce");
        }
        let ciphertext = URL_SAFE_NO_PAD
            .decode(&self.ciphertext)
            .map_err(|_| "invalid fleet epoch ciphertext encoding")?;
        if !(16..=VAULT_LIMIT + 16).contains(&ciphertext.len()) {
            return Err("invalid fleet epoch ciphertext length");
        }
        Ok(())
    }
}

pub(super) fn invalid_reply(message: &str) -> HandlerError {
    HandlerError::new("invalid_reply", message)
}

/// A vault reply body: the operation's result, or a domain refusal with its
/// code and whether the vault classed it as transient.
pub(super) enum Answer<T> {
    Done(T),
    Refused { code: String, transient: bool },
}

pub(super) fn encode_request(
    method: &'static str,
    params: impl Serialize,
) -> Result<Vec<u8>, HandlerError> {
    serde_json::to_vec(&Request { method, params })
        .map_err(|_| HandlerError::new("encode_failed", "could not encode vault request"))
}

pub(super) fn decode_answer<T: DeserializeOwned>(reply: &[u8]) -> Result<Answer<T>, HandlerError> {
    let reply: Reply<T> =
        serde_json::from_slice(reply).map_err(|_| invalid_reply("invalid fleet epoch reply"))?;
    Ok(match reply.result {
        ResultBody::Refusal(Refusal { error }) => Answer::Refused {
            transient: matches!(error.class, RefusalClass::Transient),
            code: error.code,
        },
        ResultBody::Success(value) => Answer::Done(value),
    })
}

/// Map a vault refusal to the code Entorhinal's hub readers and writers act on.
/// A missing or pending epoch key and a vault store failure are both worth
/// retrying: the readers hold their place and try again, never skipping the
/// record. Every other code passes through unchanged, so a bad tag
/// (`fleet_epoch_open_failed`) or a damaged key in the vault (`corrupt`) stops
/// the reader where it stands and is logged.
fn refused(code: &str) -> HandlerError {
    let mapped = match code {
        "fleet_epoch_pending" | "fleet_epoch_unavailable" => "epoch_key_unavailable",
        "store_error" => "vault_unavailable",
        code => code,
    };
    HandlerError::new(
        mapped,
        format!("vault refused fleet epoch operation: {code}"),
    )
}

#[derive(Serialize)]
struct Request<T> {
    method: &'static str,
    params: T,
}

#[derive(Serialize)]
struct SealParams {
    aad: String,
    plaintext: String,
}

#[derive(Serialize)]
struct OpenParams<'a> {
    aad: String,
    ciphertext: &'a str,
    epoch: u64,
    nonce: &'a str,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reply<T> {
    result: ResultBody<T>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum ResultBody<T> {
    Refusal(Refusal),
    Success(T),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Refusal {
    error: VaultError,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct VaultError {
    code: String,
    class: RefusalClass,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum RefusalClass {
    Transient,
    Permanent,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Opened {
    plaintext: String,
}

#[cfg(test)]
mod resolver_tests;

#[cfg(test)]
mod route_error_tests {
    use super::*;

    fn code_for(code: &str) -> String {
        route_error(TransportError::Refusal {
            code: code.into(),
            detail: None,
            message: None,
        })
        .code
    }

    #[test]
    fn vault_route_outages_are_retryable_and_vault_answers_keep_their_code() {
        for outage in [
            "unknown_module",
            "module_timeout",
            "target_unavailable",
            "module_reloading",
            "module_warming",
        ] {
            assert_eq!(code_for(outage), "vault_unavailable", "{outage}");
        }
        for lost in [TransportError::Unavailable, TransportError::NoReply] {
            assert_eq!(route_error(lost).code, "vault_unavailable");
        }
        for (answer, expected) in [
            ("fleet_epoch_pending", "epoch_key_unavailable"),
            ("fleet_epoch_open_failed", "fleet_epoch_open_failed"),
            ("unknown_method", "unknown_method"),
            ("invalid_params", "invalid_params"),
        ] {
            assert_eq!(code_for(answer), expected, "{answer}");
        }
    }
}
