use std::{collections::BTreeSet, time::Duration};

use entorhinal_core::{catalog_installed::CatalogInstalled, catalog_use::Membership};
use serde_json::Value;
use tokio::time::Instant;

use crate::{encode_result, HandlerError, ProjectsHandler};

pub(super) const METHOD: &str = "catalog.installed";

impl ProjectsHandler {
    pub(super) async fn catalog_installed(
        &self,
        params: Value,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        expect_empty(METHOD, params)?;
        let (_, inventory) = self.catalog_installed_snapshot(received).await?;
        encode_result(inventory)
    }

    pub(super) async fn catalog_installed_snapshot(
        &self,
        received: Instant,
    ) -> Result<(i64, CatalogInstalled), HandlerError> {
        let deadline = received + Duration::from_secs(25);
        let residence = self.residence();
        let local_box = if residence.is_none() {
            self.catalog_use_local_box(deadline).await
        } else {
            None
        };
        self.served_hub_sql()
            .run(deadline, METHOD, move |store| {
                let members = |position| {
                    residence
                        .as_ref()
                        .map_or_else(BTreeSet::new, |r| r.use_member_ids(position))
                };
                let membership = if store.hub_log_base()?.is_some() {
                    Membership::Shared(&members)
                } else {
                    Membership::Local(local_box.as_deref())
                };
                Ok(store.catalog_installed_snapshot(membership)?)
            })
            .await
    }
}

pub(super) fn expect_empty(method: &str, params: Value) -> Result<(), HandlerError> {
    if matches!(params, Value::Object(ref fields) if fields.is_empty()) {
        Ok(())
    } else {
        Err(HandlerError::new(
            "invalid_request",
            format!("{method} expects an empty params object"),
        ))
    }
}
