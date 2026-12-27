use super::*;
use serde::Serialize;

const CHECK_FLOOR_MS: i64 = 10 * 60 * 1_000;
pub(crate) const CHECK_UPDATES: &str = "catalog.check_updates";

#[derive(Default)]
pub(crate) struct UpdateChecks {
    active: tokio::sync::Mutex<Option<Active>>,
    /// Whether the last check failed for some packages. Such a check is still
    /// saved with its time, so the ten-minute floor alone would skip its retry.
    failed: AtomicBool,
    pub(super) wake: tokio::sync::Notify,
    #[cfg(test)]
    pub(crate) automatic_done: tokio::sync::Notify,
}

struct Active {
    started_at_ms: i64,
    queued: bool,
}

#[derive(Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
enum Reply {
    Started,
    Running { started_at_ms: i64 },
    Recent { checked_at_ms: i64 },
}

/// How much of the ten minutes between checks is left. A check dated in the
/// future was saved before the clock was set back, so its age is unknown and it
/// must not hold up the next one.
fn floor_remaining(now: i64, checked_at_ms: i64) -> Option<Duration> {
    let age = now.saturating_sub(checked_at_ms);
    (0..CHECK_FLOOR_MS)
        .contains(&age)
        .then(|| Duration::from_millis((CHECK_FLOOR_MS - age) as u64))
}

async fn progress(
    store: RegistryStore,
    sql: &Arc<SqlOperations>,
    detect_new_packages: bool,
) -> Result<(Option<i64>, bool), CatalogError> {
    crate::catalog_sql::run(sql.tracked(move || {
        store
            .catalog_update_check_progress(detect_new_packages)
            .map_err(|error| CatalogError::new("storage_error", error.to_string()))
    }))
    .await
}

impl ProjectsHandler {
    pub(crate) async fn catalog_check_updates(
        &self,
        params: serde_json::Value,
    ) -> Result<Vec<u8>, HandlerError> {
        crate::catalog_installed::expect_empty(CHECK_UPDATES, params)?;
        self.admit_store_write()?;
        let checks = &self.catalog_update_checks;
        let mut active = checks.active.lock().await;
        if let Some(check) = active.as_ref() {
            return crate::encode_result(Reply::Running {
                started_at_ms: check.started_at_ms,
            });
        }
        let store = self.with_store(|store| Ok(store.clone()))?;
        let (checked_at, _) = progress(store, &self.catalog_sql, false)
            .await
            .map_err(|error| HandlerError::new(&error.code, error.message))?;
        let now = (self.clock)();
        if let Some(checked_at_ms) = checked_at.filter(|&at| floor_remaining(now, at).is_some()) {
            return crate::encode_result(Reply::Recent { checked_at_ms });
        }
        *active = Some(Active {
            started_at_ms: now,
            queued: true,
        });
        self.start_catalog_poll();
        checks.wake.notify_one();
        crate::encode_result(Reply::Started)
    }
}

impl Worker {
    pub(super) async fn maybe_updates(
        &self,
        hourly: bool,
        fresh_scopes: &BTreeSet<String>,
    ) -> Result<Option<Instant>, Cow<'static, str>> {
        let enabled = self.update_work.is_some();
        #[cfg(test)]
        let enabled = enabled || self.test_update_caps.is_some();
        if !enabled {
            return Ok(None);
        }
        let mut active = self.checks.active.lock().await;
        if let Some(check) = active.as_mut() {
            if !check.queued {
                return Ok(None);
            }
            check.queued = false;
        } else {
            let store = self.store().ok_or(Cow::Borrowed("store_unavailable"))?;
            let (checked_at, unchecked) = progress(store, &self.sql, !hourly)
                .await
                .map_err(|error| error.code)?;
            if !hourly && !unchecked {
                return Ok(None);
            }
            let now = (self.clock)();
            // Skipping the hourly retry of a failed check would report a success
            // for a check that never ran. Those retries have their own backoff.
            let retries_failure = hourly && self.checks.failed.load(Ordering::Relaxed);
            let floor = checked_at
                .filter(|_| !retries_failure)
                .and_then(|at| floor_remaining(now, at));
            if let Some(remaining) = floor {
                return Ok(unchecked.then(|| Instant::now() + remaining));
            }
            *active = Some(Active {
                started_at_ms: now,
                queued: false,
            });
        }
        drop(active);

        let result = self.discover_updates(hourly, fresh_scopes).await;
        // Keep completion and admission in order: once the store notifies a
        // watch, a caller can read the finished check instead of joining it.
        let mut active = self.checks.active.lock().await;
        let (saved, result) = match result {
            Ok((poll, last_error)) => {
                let saved = self.save_updates(poll).await;
                (saved.is_ok(), saved.and(last_error.map_or(Ok(()), Err)))
            }
            Err(error) => (false, Err(error)),
        };
        self.checks.failed.store(result.is_err(), Ordering::Relaxed);
        *active = None;
        drop(active);
        if saved {
            // A slow consumer review must not delay the next registry poll.
            self.automatic_wake.notify_one();
        }
        result.map(|()| None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_check_dated_in_the_future_leaves_nothing_to_wait_for() {
        let now = 1_000_000;
        assert_eq!(
            floor_remaining(now, now),
            Some(Duration::from_millis(CHECK_FLOOR_MS as u64))
        );
        assert_eq!(
            floor_remaining(now + CHECK_FLOOR_MS - 1, now),
            Some(Duration::from_millis(1))
        );
        assert_eq!(floor_remaining(now + CHECK_FLOOR_MS, now), None);
        assert_eq!(floor_remaining(now, now + 1), None);
        assert_eq!(floor_remaining(i64::MIN, i64::MAX), None);
    }
}
