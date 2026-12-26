use std::{future::Future, sync::Arc, time::Duration};

use futures_util::{
    future::BoxFuture,
    stream::{BoxStream, Stream, StreamExt},
};
use tokio::{
    sync::watch,
    time::{sleep_until, Instant},
};

use super::{Failure, HealthGauges, Ordering, BUCKET_RESET, HUB_UNAVAILABLE};

const INITIAL_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(60);
const MAX_HUB_UNAVAILABLE_BACKOFF: Duration = Duration::from_secs(5);

pub(super) struct Subscription<T> {
    changes: Option<watch::Receiver<u64>>,
    stream: BoxStream<'static, Result<(u64, T), Failure>>,
}

enum Delivery<T> {
    Item(Result<(u64, T), Failure>),
    Ended(Failure),
    Replaced,
}

impl<T> Subscription<T> {
    pub(super) fn new(
        changes: Option<watch::Receiver<u64>>,
        stream: impl Stream<Item = Result<(u64, T), Failure>> + Send + 'static,
    ) -> Self {
        Self {
            changes,
            stream: stream.boxed(),
        }
    }

    async fn next(&mut self) -> Delivery<T> {
        tokio::select! {
            biased;
            change = async {
                match &mut self.changes {
                    Some(changes) => changes.changed().await,
                    None => std::future::pending().await,
                }
            } => match change {
                Ok(()) => Delivery::Replaced,
                Err(_) => Delivery::Ended(Failure::code("credential_maintenance_stopped")),
            },
            event = self.stream.next() => match event {
                Some(item) => Delivery::Item(item),
                None => Delivery::Ended(Failure::code("subscription_ended")),
            },
        }
    }
}

#[derive(Default)]
struct Outage {
    previous: Option<String>,
    failures: u64,
    // The lines this outage chose to log. Tests read these rather than a
    // captured subscriber: tracing caches per-callsite interest process-wide,
    // so a capture can miss lines while other tests run.
    #[cfg(test)]
    logged: Vec<String>,
}

impl Outage {
    fn failed(&mut self, feed: &str, code: String) {
        self.failures += 1;
        if self.previous.as_ref() == Some(&code) {
            return;
        }
        tracing::warn!(target: "hub_transport", feed, code, "hub subscription unavailable");
        #[cfg(test)]
        self.logged.push(format!("unavailable {code}"));
        self.previous = Some(code);
    }

    fn recovered(&mut self, feed: &str) {
        if self.previous.take().is_some() {
            tracing::info!(target: "hub_transport", feed, failures = self.failures, "hub subscription recovered");
            #[cfg(test)]
            self.logged
                .push(format!("recovered after {}", self.failures));
            self.failures = 0;
        }
    }
}

type Opening<T> = BoxFuture<'static, Result<Subscription<T>, Failure>>;
type Open<T> = dyn FnMut(Option<u64>) -> Opening<T> + Send;

struct Retry {
    at: Instant,
    hub_recovery: Option<watch::Receiver<u64>>,
}

impl Retry {
    async fn wait(&mut self) {
        if let Some(changes) = &mut self.hub_recovery {
            tokio::select! {
                () = sleep_until(self.at) => {}
                // A closed watch is not a recovery. Fall back to the timer.
                Ok(()) = changes.changed() => {}
            }
        } else {
            sleep_until(self.at).await;
        }
    }
}

pub(crate) struct Feed<T> {
    health: Arc<HealthGauges>,
    kind: Kind,
    open: Box<Open<T>>,
    /// An open in progress. Callers drop the `next_event` future whenever
    /// another branch of their `select!` wins, so the open is kept here and
    /// continues on the next call instead of starting over.
    opening: Option<Opening<T>>,
    subscription: Option<Subscription<T>>,
    cursor: Option<u64>,
    durable_cursor: bool,
    backoff: Duration,
    retry: Option<Retry>,
    outage: Outage,
    installs: u64,
    paused_for_move: bool,
}

pub(crate) enum FeedEvent<T> {
    Connected,
    Disconnected,
    BucketReset,
    Item(T),
}

enum Kind {
    Kv,
    Log,
    Epoch,
}

impl<T> Feed<T> {
    #[cfg(test)]
    pub(super) fn logged(&self) -> &[String] {
        &self.outage.logged
    }

    pub(super) fn kv<F, Fut>(health: Arc<HealthGauges>, open: F) -> Self
    where
        F: FnMut(Option<u64>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<Subscription<T>, Failure>> + Send + 'static,
    {
        Self::new(health, Kind::Kv, None, open)
    }

    pub(super) fn log<F, Fut>(health: Arc<HealthGauges>, applied: u64, open: F) -> Self
    where
        F: FnMut(Option<u64>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<Subscription<T>, Failure>> + Send + 'static,
    {
        Self::new(health, Kind::Log, Some(applied), open)
    }

    pub(super) fn epoch<F, Fut>(health: Arc<HealthGauges>, open: F) -> Self
    where
        F: FnMut(Option<u64>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<Subscription<T>, Failure>> + Send + 'static,
    {
        Self::new(health, Kind::Epoch, None, open)
    }

    fn new<F, Fut>(health: Arc<HealthGauges>, kind: Kind, cursor: Option<u64>, mut open: F) -> Self
    where
        F: FnMut(Option<u64>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<Subscription<T>, Failure>> + Send + 'static,
    {
        let installs = health.hub.movement.installs();
        Self {
            health,
            kind,
            open: Box::new(move |cursor| Box::pin(open(cursor))),
            opening: None,
            subscription: None,
            cursor,
            durable_cursor: false,
            backoff: INITIAL_BACKOFF,
            retry: None,
            outage: Outage::default(),
            installs,
            paused_for_move: false,
        }
    }

    /// Let the identity log check redeliveries against its journal and resume
    /// from committed progress, including when a snapshot is still buffered.
    pub(crate) fn with_durable_cursor(mut self) -> Self {
        self.durable_cursor = true;
        self
    }

    pub(crate) fn applied(&mut self, sequence: u64) {
        self.cursor = Some(sequence);
    }

    pub(crate) fn replay(&mut self) {
        self.set_live(false);
        self.opening = None;
        self.subscription = None;
    }

    fn name(&self) -> &'static str {
        match self.kind {
            Kind::Kv => "residence_kv",
            Kind::Log => "identity_log",
            Kind::Epoch => "fleet_epoch",
        }
    }

    fn set_live(&self, live: bool) {
        let gauge = match self.kind {
            Kind::Kv => &self.health.hub.kv_watch_live,
            Kind::Log => &self.health.hub.log_tail_live,
            Kind::Epoch => return,
        };
        gauge.store(live, Ordering::Relaxed);
    }

    fn reached(&mut self) {
        self.set_live(true);
        self.health.hub.reached();
        self.outage.recovered(self.name());
        self.backoff = INITIAL_BACKOFF;
    }

    fn retry_open(&mut self, Failure(code, hub_recovery): Failure) {
        self.subscription = None;
        // After a daemon restart the local bus can answer before its hub link
        // is back. With no established client to signal recovery, retry that
        // local refusal sooner so feeds recover promptly.
        let delay = if code == HUB_UNAVAILABLE {
            self.backoff.min(MAX_HUB_UNAVAILABLE_BACKOFF)
        } else {
            self.backoff
        };
        self.set_live(false);
        self.health.hub.failed();
        self.outage.failed(self.name(), code);
        self.retry = Some(Retry {
            at: Instant::now() + delay,
            hub_recovery,
        });
        self.backoff = (self.backoff * 2).min(MAX_BACKOFF);
    }

    /// Apply an item before asking for the next. On an apply refusal, drop the
    /// feed; a new feed starts from the caller's durable applied sequence.
    pub(crate) async fn next(&mut self) -> T {
        loop {
            if let FeedEvent::Item(item) = self.next_event().await {
                return item;
            }
        }
    }

    pub(crate) async fn next_event(&mut self) -> FeedEvent<T> {
        if matches!(self.kind, Kind::Kv | Kind::Epoch) {
            let health = self.health.clone();
            if self.paused_for_move {
                health.hub.movement.wait_seeding(false).await;
                self.paused_for_move = false;
            }
            if self.reset_for_new_hub() {
                return FeedEvent::Disconnected;
            }
            let event = tokio::select! {
                biased;
                () = health.hub.wait_for_bucket_reset() => {
                    self.opening = None;
                    self.subscription = None;
                    self.set_live(false);
                    FeedEvent::BucketReset
                }
                () = health.hub.movement.wait_seeding(true) => {
                    self.replay();
                    self.paused_for_move = true;
                    FeedEvent::Disconnected
                }
                event = self.next_event_inner() => event,
            };
            if self.reset_for_new_hub() {
                FeedEvent::Disconnected
            } else {
                event
            }
        } else {
            self.next_event_inner().await
        }
    }

    fn reset_for_new_hub(&mut self) -> bool {
        let installs = self.health.hub.movement.installs();
        if self.installs == installs {
            return false;
        }
        self.installs = installs;
        self.replay();
        true
    }

    async fn next_event_inner(&mut self) -> FeedEvent<T> {
        loop {
            if let Some(retry) = &mut self.retry {
                retry.wait().await;
                self.retry = None;
            }
            if self.subscription.is_none() {
                if self.opening.is_none() {
                    self.opening = Some((self.open)(self.cursor));
                }
                let opened = self.opening.as_mut().expect("open in progress").await;
                self.opening = None;
                match opened {
                    Ok(subscription) => {
                        self.subscription = Some(subscription);
                        self.reached();
                        return FeedEvent::Connected;
                    }
                    Err(error) if error.0 == BUCKET_RESET => {
                        self.health.hub.mark_bucket_reset();
                        return FeedEvent::BucketReset;
                    }
                    Err(error) => {
                        self.retry_open(error);
                        return FeedEvent::Disconnected;
                    }
                }
            }
            match self
                .subscription
                .as_mut()
                .expect("opened subscription")
                .next()
                .await
            {
                Delivery::Item(Ok((sequence, item))) => {
                    self.reached();
                    if self.durable_cursor || self.cursor.is_none_or(|last| sequence > last) {
                        if !self.durable_cursor {
                            self.cursor = Some(sequence);
                        }
                        return FeedEvent::Item(item);
                    }
                }
                Delivery::Item(Err(error)) if error.0 == BUCKET_RESET => {
                    self.subscription = None;
                    self.health.hub.mark_bucket_reset();
                    return FeedEvent::BucketReset;
                }
                Delivery::Item(Err(error)) | Delivery::Ended(error) => {
                    // An ordered consumer can stay open after an error without
                    // replaying. Reopen from the cursor to restore the view.
                    self.retry_open(error);
                    return FeedEvent::Disconnected;
                }
                Delivery::Replaced => {
                    self.replay();
                    return FeedEvent::Disconnected;
                }
            }
        }
    }
}

impl<T> Drop for Feed<T> {
    fn drop(&mut self) {
        self.set_live(false);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicU64;

    use futures_util::stream;
    use tokio::time::{sleep, timeout};

    use super::*;

    /// Call `next_event` like a watch loop whose one-second timer keeps
    /// winning its `select!`.
    async fn next_despite_timer(feed: &mut Feed<()>) -> FeedEvent<()> {
        loop {
            tokio::select! {
                event = feed.next_event() => return event,
                () = sleep(Duration::from_secs(1)) => {}
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn hub_feed_open_slower_than_the_callers_timer_still_connects() {
        let opens = Arc::new(AtomicU64::new(0));
        let count = opens.clone();
        let mut feed = Feed::kv(Arc::new(HealthGauges::default()), move |_| {
            count.fetch_add(1, Ordering::Relaxed);
            async {
                sleep(Duration::from_millis(1_500)).await;
                Ok(Subscription::new(None, stream::pending()))
            }
        });

        let event = timeout(Duration::from_secs(30), next_despite_timer(&mut feed))
            .await
            .expect("the timer kept restarting the open");
        assert!(matches!(event, FeedEvent::Connected));
        assert_eq!(opens.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn hub_feed_replay_abandons_an_open_in_progress() {
        let opens = Arc::new(AtomicU64::new(0));
        let count = opens.clone();
        let mut feed: Feed<()> = Feed::kv(Arc::new(HealthGauges::default()), move |_| {
            let first = count.fetch_add(1, Ordering::Relaxed) == 0;
            async move {
                if first {
                    std::future::pending::<()>().await;
                }
                Ok(Subscription::new(None, stream::pending()))
            }
        });

        assert!(timeout(Duration::from_secs(1), feed.next_event())
            .await
            .is_err());
        feed.replay();
        let event = timeout(Duration::from_secs(1), feed.next_event())
            .await
            .expect("the replay did not open again");
        assert!(matches!(event, FeedEvent::Connected));
        assert_eq!(opens.load(Ordering::Relaxed), 2);
    }
}
