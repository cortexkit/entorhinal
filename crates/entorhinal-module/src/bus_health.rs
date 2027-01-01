use std::{future::Future, sync::Mutex, time::Duration};

use cortexkit_bus_client::{BusClient, ConnectionState};
use tokio::{sync::watch, time::Instant};

const DEGRADE_AFTER: Duration = Duration::from_secs(60);

/// Tracks failed connects and automatic reconnects of local account-bus clients.
#[derive(Default)]
pub(super) struct Tracker {
    first_failure: Mutex<Option<FirstFailure>>,
    connections: Mutex<Vec<ConnectionWatch>>,
}

/// The first failed connect since the last successful one. The grace period
/// uses `at` even if the system clock changes. That monotonic clock can stop
/// while the computer sleeps, so the reported date is saved separately.
#[derive(Clone, Copy)]
struct FirstFailure {
    at: Instant,
    unix_ms: i64,
}

struct ConnectionWatch {
    state: watch::Receiver<ConnectionState>,
    maintenance: watch::Receiver<u64>,
}

pub(super) struct Outage {
    pub(super) since_ms: i64,
    pub(super) degraded: bool,
}

impl Tracker {
    /// Boxes the attempt: a bus connection's state takes about 39 KB, and every
    /// caller up to the request handler would otherwise carry it inline. In
    /// debug builds those copies overflow a 2 MiB thread stack.
    pub(super) fn connect_bus<'a, E: Send + 'a>(
        &'a self,
        attempt: impl Future<Output = Result<BusClient, E>> + Send + 'a,
    ) -> impl Future<Output = Result<BusClient, E>> + Send + 'a {
        let attempt = Box::pin(attempt);
        async move {
            let client = self.connect(attempt).await?;
            self.watch(client.connection_state(), client.connection_changes());
            Ok(client)
        }
    }

    fn watch(&self, state: watch::Receiver<ConnectionState>, maintenance: watch::Receiver<u64>) {
        let mut connections = self.connections.lock().unwrap();
        connections.retain(|watch| watch.maintenance.has_changed().is_ok());
        connections.push(ConnectionWatch { state, maintenance });
    }

    pub(super) async fn connect<T, E>(
        &self,
        attempt: impl Future<Output = Result<T, E>>,
    ) -> Result<T, E> {
        let result = attempt.await;
        self.record(result.is_ok());
        result
    }

    fn record(&self, connected: bool) {
        let mut first = self.first_failure.lock().unwrap();
        if connected {
            *first = None;
        } else {
            first.get_or_insert_with(|| FirstFailure {
                at: Instant::now(),
                unix_ms: super::unix_millis(),
            });
        }
    }

    pub(super) fn outage(&self) -> Option<Outage> {
        let mut connections = self.connections.lock().unwrap();
        // The maintenance watch closes when the BusClient is dropped; a last
        // state snapshot from a closed client is not an ongoing reconnect.
        connections.retain(|watch| watch.maintenance.has_changed().is_ok());
        // The bus client stamps a reconnect with the wall clock, so its age
        // must be read from the wall clock too: the monotonic clock stops while
        // the computer sleeps and falls behind it. A start clearly in the future
        // means the clock was set back since, so the outage's age is unknown.
        // It counts as old, or the warning would wait for the clock to catch up.
        let grace = DEGRADE_AFTER.as_millis() as i64;
        let now = super::unix_millis();
        let reconnects = connections
            .iter()
            .filter_map(|watch| match *watch.state.borrow() {
                ConnectionState::Reconnecting { since_unix_ms } => {
                    i64::try_from(since_unix_ms).ok()
                }
                _ => None,
            })
            .map(|since_ms| Outage {
                since_ms,
                degraded: !(-grace..grace).contains(&now.saturating_sub(since_ms)),
            });
        let first_failure = *self.first_failure.lock().unwrap();
        let failed_connect = first_failure.map(|first| Outage {
            since_ms: first.unix_ms,
            degraded: first.at.elapsed() >= DEGRADE_AFTER,
        });
        // A saved start can be wrong after a clock change, so the outage with
        // the earliest one can't alone decide whether to warn.
        failed_connect
            .into_iter()
            .chain(reconnects)
            .reduce(|a, b| Outage {
                since_ms: a.since_ms.min(b.since_ms),
                degraded: a.degraded || b.degraded,
            })
    }
}

#[cfg(test)]
mod tests {
    use std::{future::ready, sync::atomic::Ordering};

    use subc_client_rs::{HealthStatus, ModuleHandler};
    use tokio::time::advance;

    use super::*;
    use crate::ProjectsHandler;

    #[tokio::test(start_paused = true)]
    async fn local_bus_health_tracks_the_sdk_reconnect_timestamp() {
        let handler = ProjectsHandler::with_runtime("local-bus-reconnect".into(), || 7);
        handler.health.store_ready.store(true, Ordering::Relaxed);
        let bus = &handler.health.local_bus;
        let (state, receiver) = watch::channel(ConnectionState::Connected);
        let (maintenance, changes) = watch::channel(0);
        bus.watch(receiver, changes);

        // The client reports wall time, which the paused clock doesn't move.
        let recent = crate::unix_millis() - 30_000;
        state.send_replace(ConnectionState::Reconnecting {
            since_unix_ms: recent as u64,
        });
        let report = handler.health().await;
        assert_eq!(report.status, HealthStatus::Ok);
        assert_eq!(report.metrics.unwrap()["busUnreachableSinceMs"], recent);
        let since = crate::unix_millis() - 60_000;
        state.send_replace(ConnectionState::Reconnecting {
            since_unix_ms: since as u64,
        });
        let report = handler.health().await;
        assert_eq!(report.status, HealthStatus::Degraded);
        assert_eq!(report.detail.as_deref(), Some("bus_unreachable"));
        assert_eq!(report.metrics.unwrap()["busUnreachableSinceMs"], since);

        state.send_replace(ConnectionState::Connected);
        let report = handler.health().await;
        assert_eq!(report.status, HealthStatus::Ok);
        assert!(report
            .metrics
            .unwrap()
            .get("busUnreachableSinceMs")
            .is_none());

        state.send_replace(ConnectionState::Reconnecting {
            since_unix_ms: since as u64,
        });
        drop(maintenance);
        let report = handler.health().await;
        assert_eq!(report.status, HealthStatus::Ok);
        assert!(report
            .metrics
            .unwrap()
            .get("busUnreachableSinceMs")
            .is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn an_outage_after_long_sleep_is_reported_after_60s() {
        // The monotonic clock stands still here, as it does during sleep.
        let bus = Tracker::default();
        let since_unix_ms = crate::unix_millis() as u64 - 61_000;
        let (_state, receiver) = watch::channel(ConnectionState::Reconnecting { since_unix_ms });
        let (_maintenance, changes) = watch::channel(0);
        bus.watch(receiver, changes);
        let outage = bus.outage().unwrap();
        assert!(outage.degraded);
        assert_eq!(outage.since_ms, since_unix_ms as i64);

        // A new failed connect doesn't hide or redate the older reconnect.
        bus.record(false);
        let outage = bus.outage().unwrap();
        assert!(outage.degraded);
        assert_eq!(outage.since_ms, since_unix_ms as i64);
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_connect_is_dated_by_the_wall_clock() {
        // The two clocks drift apart by forty hours, as they do during sleep.
        let bus = Tracker::default();
        advance(Duration::from_secs(40 * 3_600)).await;
        let before = crate::unix_millis();
        bus.record(false);
        let outage = bus.outage().unwrap();
        assert!((before..=crate::unix_millis()).contains(&outage.since_ms));
        assert!(!outage.degraded);

        // Later failures of the same streak keep the first date.
        advance(Duration::from_secs(60)).await;
        bus.record(false);
        let later = bus.outage().unwrap();
        assert_eq!(later.since_ms, outage.since_ms);
        assert!(later.degraded);
    }

    #[test]
    fn a_reconnect_dated_in_the_future_is_degraded() {
        let bus = Tracker::default();
        let reconnecting = |ahead_ms: i64| ConnectionState::Reconnecting {
            since_unix_ms: (crate::unix_millis() + ahead_ms) as u64,
        };
        let (state, receiver) = watch::channel(reconnecting(30_000));
        let (_maintenance, changes) = watch::channel(0);
        bus.watch(receiver, changes);
        assert!(!bus.outage().unwrap().degraded, "a small clock correction");
        state.send_replace(reconnecting(3_600_000));
        assert!(bus.outage().unwrap().degraded, "the clock was set back");

        // Another connection that dropped just now doesn't hide it.
        let (_recent, receiver) = watch::channel(reconnecting(0));
        let (_recent_maintenance, changes) = watch::channel(0);
        bus.watch(receiver, changes);
        assert!(bus.outage().unwrap().degraded);
    }

    #[tokio::test(start_paused = true)]
    async fn local_bus_health_waits_60s_and_recovers_on_the_next_success() {
        let handler = ProjectsHandler::with_runtime("local-bus-health".into(), || 7);
        let health = &handler.health;
        let bus = &health.local_bus;
        let metric = "busUnreachableSinceMs";
        health.store_ready.store(true, Ordering::Relaxed);

        let (connection, _peer) = tokio::sync::oneshot::channel::<()>();
        let connection = bus.connect(ready(Ok::<_, ()>(connection))).await.unwrap();
        drop(connection);
        advance(Duration::from_secs(61)).await;
        let report = handler.health().await;
        assert_eq!(report.status, HealthStatus::Ok, "deliberate close");
        assert!(report.metrics.unwrap().get(metric).is_none());

        let failure = Err::<(), _>("connect refused");
        assert_eq!(bus.connect(ready(failure)).await, failure);
        let since = bus.outage().unwrap().since_ms;
        advance(Duration::from_secs(59)).await;
        assert_eq!(bus.connect(ready(failure)).await, failure);
        let report = handler.health().await;
        assert_eq!(report.status, HealthStatus::Ok, "59s of failed connects");
        assert_eq!(report.summary, None);
        assert_eq!(report.detail, None);
        assert_eq!(report.metrics.unwrap()[metric], since);

        advance(Duration::from_secs(1)).await;
        let report = handler.health().await;
        assert_eq!(
            report.status,
            HealthStatus::Degraded,
            "60s of failed connects"
        );
        assert_eq!(
            report.summary.as_deref(),
            Some("This computer can't reach the local message bus.")
        );
        assert_eq!(report.detail.as_deref(), Some("bus_unreachable"));
        assert_eq!(report.metrics.unwrap()[metric], since);

        health.store_opening.store(true, Ordering::Relaxed);
        let report = handler.health().await;
        assert_eq!(report.status, HealthStatus::Degraded);
        assert_eq!(
            report.detail.as_deref(),
            Some("projects storage lease is held by an exiting predecessor; retrying")
        );
        assert_eq!(
            report.summary.as_deref(),
            Some("Waiting for the previous run to release the Fonsos and Projects store.")
        );
        assert_eq!(report.metrics.unwrap()[metric], since);
        health.store_opening.store(false, Ordering::Relaxed);
        health.store_ready.store(false, Ordering::Relaxed);
        let report = handler.health().await;
        assert_eq!(report.status, HealthStatus::Failing);
        assert_eq!(
            report.summary.as_deref(),
            Some("The Fonsos and Projects store isn't open."),
            "the store failure takes precedence over the bus outage"
        );
        assert_eq!(
            report.detail.as_deref(),
            Some("projects storage is not ready")
        );
        assert_eq!(report.metrics.unwrap()[metric], since);
        health.store_ready.store(true, Ordering::Relaxed);

        bus.connect(ready(Ok::<_, ()>(()))).await.unwrap();
        let report = handler.health().await;
        assert_eq!(report.status, HealthStatus::Ok, "one successful connect");
        assert_eq!(report.detail, None);
        assert!(report.metrics.unwrap().get(metric).is_none());

        for gauge in [&health.log_state, &health.move_errors] {
            gauge.store(1, Ordering::Relaxed);
            let report = handler.health().await;
            assert_eq!(report.status, HealthStatus::Degraded);
            assert_eq!(report.detail, None);
            assert!(report.metrics.unwrap().get(metric).is_none());
            gauge.store(0, Ordering::Relaxed);
        }

        let restarted = crate::unix_millis();
        assert_eq!(bus.connect(ready(failure)).await, failure);
        let report = handler.health().await;
        assert_eq!(
            report.status,
            HealthStatus::Ok,
            "a new streak starts at zero"
        );
        let since = report.metrics.unwrap()[metric].as_i64().unwrap();
        assert!((restarted..=crate::unix_millis()).contains(&since));
    }
}
