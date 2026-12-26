//! Revocation of the live, machine-local grants served by `permissions.list`.

use crate::{
    agent::consent::{grant_live, revoke_grant_row},
    catalog::CatalogWriteError,
    RegistryError, RegistryStore,
};
use serde::Serialize;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RevokeOutcome {
    Revoked,
    NotFound,
    /// Legacy wire outcome. Revokes no longer compare wall-clock timestamps.
    KeptRegranted,
}

impl RegistryStore {
    /// Every approval has a fresh ID, so a delayed revoke can only affect the
    /// grant it names even if the wall clock moved backward.
    /// The request timestamp is accepted for compatibility but ignored.
    pub fn revoke_permission_grant(
        &self,
        id: &str,
        _requested_at_ms: Option<i64>,
        now: i64,
        principal: &serde_json::Value,
    ) -> Result<RevokeOutcome, CatalogWriteError> {
        let consent = self
            .db
            .with_conn_fenced(|tx| Ok(grant_live(tx, id, None)? && revoke_grant_row(tx, id, now)?))
            .map_err(|error| CatalogWriteError::Store(RegistryError::Store(error)))?;
        if consent {
            return Ok(RevokeOutcome::Revoked);
        }
        self.revoke_publisher_grant_outcome(id, now, principal)
    }
}
