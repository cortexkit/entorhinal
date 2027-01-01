//! Scoped log capture for tests that share one process.
//!
//! `tracing` remembers per log call whether anybody listens. That memory is
//! process-wide, and a parallel test without a subscriber can reset it just as a
//! capturing test starts, which then misses its line. A global subscriber that
//! takes everything and keeps nothing means somebody always listens.

use std::sync::Once;

use tracing::{subscriber::DefaultGuard, Dispatch};

fn listen_everywhere() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        tracing::subscriber::set_global_default(tracing_subscriber::registry())
            .expect("no test installs another global subscriber");
    });
}

pub(crate) fn set_default(subscriber: impl Into<Dispatch>) -> DefaultGuard {
    listen_everywhere();
    tracing::dispatcher::set_default(&subscriber.into())
}

pub(crate) fn with_default<T>(subscriber: impl Into<Dispatch>, run: impl FnOnce() -> T) -> T {
    listen_everywhere();
    tracing::dispatcher::with_default(&subscriber.into(), run)
}
