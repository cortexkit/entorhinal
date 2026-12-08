use std::{collections::BTreeSet, time::Duration};

use entorhinal_core::catalog_use::Membership;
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
        if !matches!(params, Value::Object(ref fields) if fields.is_empty()) {
            return Err(HandlerError::new(
                "invalid_request",
                "catalog.installed expects an empty params object",
            ));
        }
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
                encode_result(store.catalog_installed(membership)?)
            })
            .await
    }
}
