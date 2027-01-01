use crate::hub_recovery::{self, OriginIntents, Request, Service};

use super::*;

impl<T: LogTransport, U: Trust + Send + Sync + 'static> IdentityLog<T, U> {
    pub(super) async fn run_recovery(
        &self,
        request: Request,
        sql: HubSql,
        deadline: Instant,
    ) -> Result<Value, HandlerError> {
        let snapshot = hub_recovery::snapshot(&sql, deadline).await?;
        let bucket = if let (Some(hub), Some(fleet)) = (&snapshot.hub_id, &snapshot.fleet_id) {
            let budget = deadline.min(Instant::now() + Duration::from_secs(2));
            self.link
                .transport
                .recovery_bucket(hub, fleet, budget)
                .await
                .ok()
        } else {
            None
        };
        Service {
            sql,
            snapshot,
            membership: self.membership.as_ref(),
            signer: self.link.signer.as_ref(),
            vault: self.link.vault.as_ref(),
            machine: self.membership.own_box(),
            bucket,
            deadline,
        }
        .run(request)
        .await
    }

    /// Retry after a vault outage or a busy writer. A missing admission instead
    /// waits for the applied cursor to move.
    pub(super) async fn finish_origin_intents(
        &self,
        confirmed: Option<&str>,
        deadline: Instant,
    ) -> bool {
        match self.sign_origin_intents(confirmed, deadline).await {
            Ok(retry) => retry,
            Err(error) => {
                tracing::debug!(
                    code = error.code,
                    "permission recovery origin signing deferred"
                );
                true
            }
        }
    }

    async fn origin_rows(&self, deadline: Instant) -> Result<Vec<(String, Vec<u8>)>, HandlerError> {
        let own = self.box_id.to_string();
        self.sql
            .run(deadline, "hub_recovery_intents", move |store| {
                Ok(store.hub_recovery_intents(&own)?)
            })
            .await
    }

    async fn sign_origin_intents(
        &self,
        confirmed: Option<&str>,
        deadline: Instant,
    ) -> Result<bool, HandlerError> {
        let mut rows = self.origin_rows(deadline).await?;
        if rows.is_empty() {
            return Ok(false);
        }
        // Confirmed apply already holds this writer; a tail resume must not
        // prepare the same envelopes concurrently with that apply.
        let _guard = if confirmed.is_none() {
            let Ok(guard) = self.writer.try_lock() else {
                return Ok(true);
            };
            rows = self.origin_rows(deadline).await?;
            Some(guard)
        } else {
            None
        };
        let scope = hub_recovery::snapshot(&self.sql, deadline).await?;
        Service {
            sql: self.sql.clone(),
            snapshot: scope,
            membership: self.membership.as_ref(),
            signer: self.link.signer.as_ref(),
            vault: self.link.vault.as_ref(),
            machine: self.membership.own_box(),
            bucket: None,
            deadline,
        }
        .sign_intents(OriginIntents::new(rows), confirmed)
        .await?;
        Ok(false)
    }
}
