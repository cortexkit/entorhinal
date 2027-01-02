//! The vault-backed key source for joining another fleet's hub.
//!
//! The vault keeps this computer's current fleet and at most one other "held"
//! fleet. Joining reads the target fleet's keys from the held scope, makes it
//! current, and then drops the old fleet. Every refusal is mapped so that a join
//! waits, or stops with a code a person can act on, and never proceeds halfway.

use std::{
    collections::HashSet,
    sync::{Arc, Mutex, OnceLock},
};

use async_trait::async_trait;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::Value;

use super::{
    vault::{
        decode_answer, encode_request, invalid_reply, Answer, EpochStatus, Imported, VaultCall,
    },
    HandlerError, VAULT_LIMIT,
};
use crate::hub_join::{self, JoinKeys, Sealed};

pub(crate) struct VaultJoinKeys {
    call: Arc<dyn VaultCall>,
    naming: Mutex<Naming>,
}

#[derive(Default)]
struct Naming {
    /// The fleet id this computer last asked the vault to name as its current
    /// fleet. A later `fleet_unnamed` refusal retries naming with it once.
    fleet: Option<String>,
    /// The vault refused that name because its current fleet already has a
    /// different one. Until a later naming succeeds, a new join review stops.
    conflict: bool,
}

enum Failure {
    /// The vault answered with a domain refusal body.
    Refused { code: String, transient: bool },
    /// The request never reached the operation: the route failed, or the vault
    /// sent a transport error frame such as `unknown_method`.
    Transport(HandlerError),
}

impl VaultJoinKeys {
    pub(crate) fn new(call: Arc<dyn VaultCall>) -> Self {
        Self {
            call,
            naming: Mutex::default(),
        }
    }

    async fn send<T: DeserializeOwned>(
        &self,
        method: &'static str,
        params: impl Serialize,
    ) -> Result<T, Failure> {
        let request = encode_request(method, params).map_err(Failure::Transport)?;
        let reply = self
            .call
            .send(method, request)
            .await
            .map_err(Failure::Transport)?;
        match decode_answer(&reply).map_err(Failure::Transport)? {
            Answer::Done(value) => Ok(value),
            Answer::Refused { code, transient } => Err(Failure::Refused { code, transient }),
        }
    }

    /// Send an operation that needs the current fleet to be named. If the vault
    /// answers `fleet_unnamed`, name it again with the id this computer last
    /// asked for, then send the operation one more time.
    async fn send_named<T: DeserializeOwned>(
        &self,
        method: &'static str,
        params: impl Serialize + Copy,
        map_error: fn(Failure) -> HandlerError,
    ) -> Result<T, HandlerError> {
        match self.send(method, params).await {
            Err(Failure::Refused { code, .. })
                if code == "fleet_unnamed" && self.rename().await =>
            {
                self.send(method, params).await.map_err(map_error)
            }
            other => other.map_err(map_error),
        }
    }

    async fn rename(&self) -> bool {
        let fleet = self.naming.lock().unwrap().fleet.clone();
        match fleet {
            Some(fleet) => self.name_current(&fleet).await.is_ok(),
            None => false,
        }
    }

    /// Import a key wrap from the target fleet's computers into the vault's
    /// scope for that fleet: the held scope before the join adopts it, and the
    /// current scope after, when the selected fleet commits a new key while
    /// the join is still replaying its log. The vault accepts the wrap only if
    /// it is addressed to this computer and its sender is not removed from
    /// that fleet.
    pub(crate) async fn import(&self, fleet: &str, wrap: &Value) -> Result<Imported, HandlerError> {
        check_fleet(fleet)?;
        self.send_named(
            "fleet.epoch_import",
            ImportParams { fleet, wrap },
            join_error,
        )
        .await
    }

    pub(super) async fn epoch_status(&self, fleet: &str) -> Result<EpochStatus, HandlerError> {
        check_fleet(fleet)?;
        self.send("fleet.epoch_status", FleetParams { fleet })
            .await
            .map_err(join_error)
    }

    pub(super) async fn adopt_for_restore(&self, fleet: &str) -> Result<(), HandlerError> {
        self.adopt_fleet(fleet, |failure| match failure {
            Failure::Refused { code, .. } if code == "fleet_epoch_pending" => {
                HandlerError::new(&code, "the current fleet has a pending epoch")
            }
            other => join_error(other),
        })
        .await
    }

    async fn adopt_fleet(
        &self,
        fleet: &str,
        map_error: fn(Failure) -> HandlerError,
    ) -> Result<(), HandlerError> {
        check_fleet(fleet)?;
        let reply: Adopted = self
            .send_named("fleet.adopt", FleetParams { fleet }, map_error)
            .await?;
        same_fleet(&reply.fleet, fleet)
    }
}

#[async_trait]
impl JoinKeys for VaultJoinKeys {
    async fn name_current(&self, fleet: &str) -> Result<(), HandlerError> {
        check_fleet(fleet)?;
        self.naming.lock().unwrap().fleet = Some(fleet.into());
        let result = self
            .send::<Named>("fleet.name_current", FleetParams { fleet })
            .await
            .map_err(join_error)
            .and_then(|reply| same_fleet(&reply.fleet, fleet));
        {
            let mut naming = self.naming.lock().unwrap();
            if naming.fleet.as_deref() == Some(fleet) {
                naming.conflict = result
                    .as_ref()
                    .is_err_and(|error| error.code == "fleet_name_conflict");
            }
        }
        if let Err(error) = &result {
            report_naming(fleet, error);
        }
        result
    }

    fn remember_current(&self, fleet: &str) {
        let mut naming = self.naming.lock().unwrap();
        if naming.fleet.is_none() {
            naming.fleet = Some(fleet.into());
        }
    }

    async fn request(&self, fleet: &str, through_epoch: u64) -> Result<(), HandlerError> {
        if self.naming.lock().unwrap().conflict {
            return Err(name_conflict());
        }
        let held = self.status(fleet).await?;
        if !(1..=through_epoch).all(|epoch| held.contains(&epoch)) {
            return Err(hub_join::keys_pending());
        }
        Ok(())
    }

    async fn status(&self, fleet: &str) -> Result<Vec<u64>, HandlerError> {
        Ok(self.epoch_status(fleet).await?.held)
    }

    async fn import(&self, fleet: &str, wrap: &Value) -> Result<(), HandlerError> {
        VaultJoinKeys::import(self, fleet, wrap).await.map(|_| ())
    }

    async fn open(
        &self,
        fleet: &str,
        epoch: u64,
        sealed: Sealed<'_>,
    ) -> Result<Vec<u8>, HandlerError> {
        check_fleet(fleet)?;
        let body = sealed.body;
        if epoch != body.epoch {
            return Err(HandlerError::new(
                "invalid_params",
                "the requested epoch differs from the sealed record's epoch",
            ));
        }
        let opened: Opened = self
            .send(
                "fleet.epoch_open",
                OpenParams {
                    aad: URL_SAFE_NO_PAD.encode(sealed.aad),
                    ciphertext: &body.ciphertext,
                    epoch: body.epoch,
                    fleet,
                    nonce: &body.nonce,
                },
            )
            .await
            .map_err(join_error)?;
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

    async fn adopt(&self, fleet: &str) -> Result<(), HandlerError> {
        self.adopt_fleet(fleet, join_error).await
    }

    async fn drop(&self, fleet: &str) -> Result<(), HandlerError> {
        check_fleet(fleet)?;
        match self
            .send::<Dropped>("fleet.drop", FleetParams { fleet })
            .await
        {
            Ok(reply) => same_fleet(&reply.fleet, fleet),
            // A vault without fleet scopes cannot hold another fleet's keys,
            // so there is nothing to release.
            Err(Failure::Transport(error)) if error.code == "unknown_method" => Ok(()),
            Err(failure) => Err(join_error(failure)),
        }
    }
}

/// Map a vault failure to the code the hub join acts on.
///
/// - Keys the vault does not hold yet wait as `join_keys_pending`. So does a
///   vault that predates fleet scopes: it answers `unknown_method` for the new
///   operations and `invalid_params` for the `fleet` selector it cannot decode.
///   Such a computer can never start a join it cannot finish.
/// - Other transient failures wait as `vault_unavailable`.
/// - Permanent refusals keep the vault's code and stop the join.
fn join_error(failure: Failure) -> HandlerError {
    match failure {
        Failure::Refused { code, transient } => match code.as_str() {
            "fleet_epoch_unavailable"
            | "fleet_epoch_pending"
            | "fleet_not_held"
            | "fleet_unnamed" => hub_join::keys_pending(),
            _ if transient => unavailable(&code),
            _ => HandlerError::new(
                code.as_str(),
                format!("vault refused the fleet operation: {code}"),
            ),
        },
        Failure::Transport(error) => match error.code.as_str() {
            "unknown_method" | "invalid_params" => HandlerError::new(
                "join_keys_pending",
                "this computer's vault cannot hold another fleet's keys; update the vault",
            ),
            "vault_unavailable" | "module_warming" | "module_reloading" | "module_timeout"
            | "target_unavailable" | "unknown_module" => {
                // The vault route reports every outage as `vault_unavailable`
                // and names the daemon's own code only in the message.
                unavailable(&format!("{}: {}", error.code, error.message))
            }
            _ => error,
        },
    }
}

fn unavailable(cause: &str) -> HandlerError {
    HandlerError::new(
        "vault_unavailable",
        format!("the vault could not answer the fleet operation: {cause}"),
    )
}

fn name_conflict() -> HandlerError {
    HandlerError::new(
        "fleet_name_conflict",
        "this computer's vault names its current fleet differently from its hub log; check which fleet this computer belongs to",
    )
}

/// Naming runs on every hub reconnect and never stops the hub tail, so its
/// failures are only logged: once per process for each distinct outcome.
fn report_naming(fleet: &str, error: &HandlerError) {
    static SEEN: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    let conflict = error.code == "fleet_name_conflict";
    let key = if conflict {
        format!("{}:{fleet}", error.code)
    } else {
        format!("{}:{}", error.code, error.message)
    };
    if !SEEN.get_or_init(Mutex::default).lock().unwrap().insert(key) {
        return;
    }
    if conflict {
        tracing::error!(
            fleet,
            "the vault's current fleet already has a different name; joining another hub stays blocked until a person checks this computer's fleet"
        );
    } else {
        tracing::warn!(fleet, code = %error.code, message = %error.message, "could not name this computer's fleet in the vault");
    }
}

/// Fleet ids are the hub log's first entry id. The vault accepts 32 to 64
/// lowercase hex characters, so anything else would only come back as
/// `invalid_params`, which this source reads as an older vault.
pub(super) fn check_fleet(fleet: &str) -> Result<(), HandlerError> {
    if (32..=64).contains(&fleet.len())
        && fleet
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        Ok(())
    } else {
        Err(HandlerError::new("invalid_params", "invalid fleet id"))
    }
}

fn same_fleet(replied: &str, fleet: &str) -> Result<(), HandlerError> {
    if replied == fleet {
        Ok(())
    } else {
        Err(invalid_reply("vault answered for a different fleet"))
    }
}

// Field order is alphabetical, matching the vault's published request samples.
#[derive(Clone, Copy, Serialize)]
struct FleetParams<'a> {
    fleet: &'a str,
}

#[derive(Clone, Copy, Serialize)]
struct ImportParams<'a> {
    fleet: &'a str,
    wrap: &'a Value,
}

#[derive(Serialize)]
struct OpenParams<'a> {
    aad: String,
    ciphertext: &'a str,
    epoch: u64,
    fleet: &'a str,
    nonce: &'a str,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Named {
    fleet: String,
    #[serde(rename = "named")]
    _named: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Adopted {
    fleet: String,
    #[serde(rename = "adopted")]
    _adopted: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Dropped {
    fleet: String,
    #[serde(rename = "dropped")]
    _dropped: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Opened {
    plaintext: String,
}

#[cfg(test)]
#[path = "join_keys_tests.rs"]
mod tests;

#[cfg(test)]
mod outage_tests {
    use super::*;

    #[test]
    fn a_vault_outage_keeps_the_daemons_own_code_in_its_message() {
        let error = join_error(Failure::Transport(HandlerError::new(
            "vault_unavailable",
            "fleet epoch route unavailable: module_reloading",
        )));
        assert_eq!(error.code, "vault_unavailable");
        assert!(
            error.message.contains("module_reloading"),
            "{}",
            error.message
        );
    }
}
