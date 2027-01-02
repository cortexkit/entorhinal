use super::*;
use crate::{catalog_agent::TrustFactory, move_driver::SqlOperations};
use futures_util::{stream, StreamExt};
use std::{borrow::Cow, sync::Weak};
use tokio::sync::Notify;

type StoreSlot = Weak<Mutex<Option<RegistryStore>>>;

fn local_store(slot: &StoreSlot) -> Result<RegistryStore, HandlerError> {
    slot.upgrade()
        .and_then(|s| s.lock().unwrap().clone())
        .filter(|s| !s.is_foreign())
        .ok_or_else(|| {
            error(
                "store_unavailable",
                "The theme store is not open on this computer.",
            )
        })
}

pub(crate) async fn poll(
    slot: StoreSlot,
    sources: Arc<TrustFactory>,
    sql: Arc<SqlOperations>,
    commits: Arc<Notify>,
    clock: fn() -> i64,
) -> Result<(), Cow<'static, str>> {
    let read_slot = slot.clone();
    let context = crate::catalog_sql::run(sql.tracked(move || {
        let store = local_store(&read_slot)?;
        let rows = store.theme_metadata(|tx| store::all(tx, None))?;
        let rows: Vec<_> = rows
            .into_iter()
            .filter(|row| row.view.state != store::State::Removed)
            .collect();
        if rows.is_empty() {
            return Ok::<_, HandlerError>(None);
        }
        let mut trust = sources(store, REGISTRY_SCOPE).map_err(proof_error)?;
        trust.use_weak_store(read_slot);
        Ok(Some((rows, trust)))
    }))
    .await
    .map_err(|e| Cow::Owned(e.code))?;
    let Some((rows, mut trust)) = context else {
        return Ok(());
    };
    trust.use_tracked_sql(sql.clone());
    trust.clock = clock;

    // Both endpoints are bounded by the registry client. Each installation is
    // checked independently so one broken answer cannot hide another removal.
    let results = stream::iter(rows)
        .map(|row| {
            let mut trust = trust.clone();
            let slot = slot.clone();
            let commits = commits.clone();
            let sql = sql.clone();
            async move {
                let name = wire::name(&row.view.name)?;
                let looks = wire::looks(trust.theme_client(), &name).await;
                let status = if row.status.registry_url == trust.registry().url
                    && row.incarnation == trust.registry().incarnation
                {
                    Some(
                        trust
                            .poll_theme_status(&row.status, &row.view.archive_sha256)
                            .await
                            .map_err(network),
                    )
                } else {
                    // A different registry may serve the same name, but cannot
                    // change the signed status of the bytes we already installed.
                    None
                };
                let candidate = status
                    .as_ref()
                    .and_then(|status| status.as_ref().ok())
                    .cloned();
                let registry = trust.registry().clone();
                let listing = looks
                    .as_ref()
                    .ok()
                    .map(|looks| wire::listed(looks).map(str::to_owned));
                if candidate.is_some() || listing.is_some() {
                    crate::catalog_sql::run(sql.tracked(move || {
                        let store = local_store(&slot)?;
                        let listing = listing.as_ref().map(|version| version.as_deref());
                        if store::observe(&store, &row, &registry, candidate.as_ref(), listing)? {
                            commits.notify_waiters();
                        }
                        Ok::<_, HandlerError>(())
                    }))
                    .await?;
                }
                status.transpose()?;
                looks?;
                Ok::<_, HandlerError>(())
            }
        })
        .buffer_unordered(4)
        .collect::<Vec<_>>()
        .await;
    results
        .into_iter()
        .find_map(Result::err)
        .map_or(Ok(()), |error| {
            tracing::warn!(code = %error.code, "hourly theme check did not complete successfully");
            Err(Cow::Borrowed("catalog_poll_failed"))
        })
}

pub(crate) async fn sweep_at_start(store: RegistryStore, sql: &Arc<SqlOperations>) {
    let _ = crate::catalog_sql::run(sql.tracked(move || {
        store::cleanup(&store);
        Ok::<_, HandlerError>(())
    }))
    .await;
}
