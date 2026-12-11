//! Revocation of the live, machine-local grants served by `permissions.list`.

use crate::{
    agent::consent::{live_grant_time, revoke_grant_row},
    catalog::CatalogWriteError,
    RegistryError, RegistryStore,
};
use serde::Serialize;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RevokeOutcome {
    Revoked,
    NotFound,
    KeptRegranted,
}

impl RegistryStore {
    /// A delayed revoke compares and updates within the grant's write transaction,
    /// so a refresh cannot slip between checking its timestamp and revoking it.
    /// Direct revokes have no timestamp cutoff.
    pub fn revoke_permission_grant(
        &self,
        id: &str,
        requested_at_ms: Option<i64>,
        now: i64,
        principal: &serde_json::Value,
    ) -> Result<RevokeOutcome, CatalogWriteError> {
        let consent = self
            .db
            .with_conn_fenced(|tx| {
                let Some(granted) = live_grant_time(tx, id, None)? else {
                    return Ok(RevokeOutcome::NotFound);
                };
                if requested_at_ms.is_some_and(|requested| granted > requested) {
                    return Ok(RevokeOutcome::KeptRegranted);
                }
                Ok(if revoke_grant_row(tx, id, now)? {
                    RevokeOutcome::Revoked
                } else {
                    RevokeOutcome::NotFound
                })
            })
            .map_err(|error| CatalogWriteError::Store(RegistryError::Store(error)))?;
        if consent != RevokeOutcome::NotFound {
            return Ok(consent);
        }
        self.revoke_publisher_grant_before(id, requested_at_ms, now, principal)
    }
}
