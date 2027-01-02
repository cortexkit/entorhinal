use std::{collections::BTreeSet, time::Duration};

use entorhinal_core::{catalog_installed::CatalogInstalled, catalog_use::Membership};
use serde_json::Value;
use tokio::time::Instant;

use crate::{catalog_sql, encode_result, HandlerError, ProjectsHandler};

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
        let ((revision, mut inventory), folder, shared) = self
            .served_hub_sql()
            .run(deadline, METHOD, move |store| {
                let members = |position| {
                    residence
                        .as_ref()
                        .map_or_else(BTreeSet::new, |r| r.use_member_ids(position))
                };
                let shared = store.hub_log_base()?.is_some();
                let membership = if shared {
                    Membership::Shared(&members)
                } else {
                    Membership::Local(local_box.as_deref())
                };
                let ready = residence
                    .as_ref()
                    .is_some_and(|residence| residence.ready());
                Ok((
                    store.catalog_installed_snapshot(membership, ready)?,
                    store.store_folder().to_path_buf(),
                    shared,
                ))
            })
            .await?;
        // Read after the store: the install worker records attribution before
        // the code, so this snapshot can match the two.
        let held = self
            .catalog_agent
            .install_failure_context
            .lock()
            .unwrap()
            .clone();
        if shared && self.catalog_uses_behind() {
            // Link changes wake the installed watch through the identity
            // log's commit signal, even when the local rows did not change.
            inventory.mark_uses_behind();
        }
        if let Some((code, context)) = held {
            inventory.name_pending_error_module(
                &code,
                &context.module_id,
                context.package.as_deref(),
            );
        }
        catalog_sql::until(deadline, METHOD, move || {
            let inventory = inventory
                .with_held_manifests(&folder, deadline.into_std())
                .ok_or_else(|| catalog_sql::expired(METHOD))?;
            Ok((revision, inventory))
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
