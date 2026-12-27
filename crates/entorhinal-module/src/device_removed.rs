//! Account-local durable reader of Callosum's device removals. Each removal is
//! acknowledged only after the shared hub has stored everything it calls for:
//! the epoch without the removed computer, and its `member.removed` entry.
//!
//! Several computers removed at once leave Callosum's roster together. The hub
//! refuses to drop only one of them, because it can't tell why the others are
//! missing, so the reader hands it the queued removals together.

use std::{future::Future, sync::Weak, time::Duration};

use async_trait::async_trait;
#[cfg(not(test))]
use cortexkit_bus_client::{BusClient, BusClientOptions, EventDelivery, EventItem, EventReader};
use cortexkit_bus_naming::EventSubject;
use tokio::{sync::Notify, time::Instant};

use super::{hub_epoch::MEMBERS_INCOMPLETE, HandlerError, ProjectsHandler};
#[cfg(not(test))]
use super::{log_client::SubcConnector, MODULE_ID};

#[cfg(not(test))]
const DURABLE: &str = "m_entorhinal";
const CALLOSUM: &str = "callosum";
const DELIVERY_BOUND: Duration = Duration::from_secs(60);
const INITIAL_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(60);
/// How many further deliveries one refused removal may read, and how long to
/// wait for each. Only removals already queued matter, so the wait is short.
const MAX_QUEUED: usize = 16;
const QUEUED_WAIT: Duration = Duration::from_millis(150);

#[async_trait]
trait Delivery: Send {
    fn subject(&self) -> &EventSubject;
    fn body(&self) -> &[u8];
    async fn ack(self) -> Result<(), String>;
    async fn term(self) -> Result<(), String>;
}

#[async_trait]
trait Inbox: Send {
    type Delivery: Delivery;
    async fn next(&mut self) -> Result<Option<Self::Delivery>, String>;
}

#[async_trait]
trait Intake: Send + Sync {
    /// Whether the shared hub's epoch controller is running. Nothing may be
    /// pulled before that, because no one could store the removal.
    fn ready(&self) -> bool;
    /// Store these removals together. `Ok` means all of them can be
    /// acknowledged.
    async fn remove_batch(&self, bodies: &[&[u8]], deadline: Instant) -> Result<(), HandlerError>;
}

#[async_trait]
impl Intake for Weak<ProjectsHandler> {
    fn ready(&self) -> bool {
        self.upgrade()
            .is_some_and(|handler| handler.has_device_removal_intake())
    }

    async fn remove_batch(&self, bodies: &[&[u8]], deadline: Instant) -> Result<(), HandlerError> {
        let handler = self
            .upgrade()
            .ok_or_else(|| HandlerError::new("hub_not_ready", "the module is stopping"))?;
        handler.hub_device_removed_batch(bodies, deadline).await
    }
}

#[async_trait]
#[cfg(not(test))]
impl Delivery for EventDelivery {
    fn subject(&self) -> &EventSubject {
        &self.subject
    }

    fn body(&self) -> &[u8] {
        &self.body
    }

    async fn ack(self) -> Result<(), String> {
        EventDelivery::ack(&self).await.map_err(|e| e.to_string())
    }

    async fn term(self) -> Result<(), String> {
        EventDelivery::term(&self).await.map_err(|e| e.to_string())
    }
}

#[cfg(not(test))]
struct BusInbox {
    /// Keeps the connection's credentials renewed while `reader` is in use.
    _client: BusClient,
    reader: EventReader,
}

#[cfg(not(test))]
impl BusInbox {
    async fn connect(
        connector: &SubcConnector,
        reachability: &super::bus_health::Tracker,
    ) -> Result<Self, String> {
        let consumer = connector.consumer().await.map_err(|e| format!("{e:?}"))?;
        let mut options = BusClientOptions::new(MODULE_ID).map_err(|e| e.to_string())?;
        options.startup_grace = Duration::ZERO;
        let client = reachability
            .connect_bus(BusClient::connect(consumer, options))
            .await
            .map_err(|e| e.to_string())?;
        let reader = client
            .event_reader(DURABLE)
            .await
            .map_err(|e| e.to_string())?;
        Ok(Self {
            _client: client,
            reader,
        })
    }
}

#[async_trait]
#[cfg(not(test))]
impl Inbox for BusInbox {
    type Delivery = EventDelivery;

    async fn next(&mut self) -> Result<Option<EventDelivery>, String> {
        match self.reader.next().await.map_err(|e| e.to_string())? {
            EventItem::Delivery(item) => Ok(Some(item)),
            EventItem::Malformed(item) => {
                tracing::warn!(reason = ?item.reason, "discarding a malformed device removal delivery");
                item.term().await.map_err(|e| e.to_string())?;
                Ok(None)
            }
            _ => Err("unrecognized device removal delivery".into()),
        }
    }
}

fn is_device_removal(subject: &EventSubject) -> bool {
    subject.module == CALLOSUM
        && subject.event == "device_removed"
        && subject.version == 1
        && subject.reader.is_none()
}

struct Worker<I> {
    intake: I,
}

impl<I: Intake> Worker<I> {
    /// `wake` cuts a wait short when the epoch controller starts or a roster
    /// watch advances; `hub_changed` wakes as soon as a join or hub move ends.
    async fn run<B, F>(self, wake: &Notify, hub_changed: &Notify, mut connect: impl FnMut() -> F)
    where
        B: Inbox,
        F: Future<Output = Result<B, String>>,
    {
        let mut backoff = INITIAL_BACKOFF;
        loop {
            // Enable the broadcast waiter before sampling readiness so a
            // concurrent join completion cannot slip between the check and
            // `select!`.
            let mut hub_wait = std::pin::pin!(hub_changed.notified());
            hub_wait.as_mut().enable();
            if self.intake.ready() {
                let result = async {
                    let mut inbox = connect().await?;
                    while self.intake.ready() {
                        self.step(&mut inbox).await?;
                        backoff = INITIAL_BACKOFF;
                    }
                    Ok::<_, String>(())
                }
                .await;
                if let Err(error) = result {
                    tracing::warn!(%error, "device removal reader will retry");
                }
                if !self.intake.ready() {
                    continue;
                }
            }
            tokio::select! {
                _ = wake.notified() => backoff = INITIAL_BACKOFF,
                _ = &mut hub_wait => {
                    if self.intake.ready() {
                        backoff = INITIAL_BACKOFF;
                    }
                }
                _ = tokio::time::sleep(backoff) => backoff = (backoff * 2).min(MAX_BACKOFF),
            }
        }
    }

    /// An error leaves the delivery unacknowledged, so the bus sends it again.
    async fn step(&self, inbox: &mut impl Inbox) -> Result<(), String> {
        let Some(item) = inbox.next().await? else {
            return Ok(());
        };
        if !is_device_removal(item.subject()) {
            return discard_subject(item).await;
        }
        let deadline = Instant::now() + DELIVERY_BOUND;
        let Err(error) = self.intake.remove_batch(&[item.body()], deadline).await else {
            return item.ack().await;
        };
        if error.code == MEMBERS_INCOMPLETE {
            return self.remove_with_queued(item, error, inbox, deadline).await;
        }
        match error.code.as_str() {
            "record_invalid" => discard_invalid(item, &error).await,
            // A phone was removed, or this computer itself was. Neither
            // changes the hub from here.
            "removal_box_unknown" | "member_episode_invalid" => {
                tracing::info!(
                    code = error.code,
                    message = error.message,
                    "device removal needs no hub change"
                );
                item.ack().await
            }
            _ => Err(retry_later(&error)),
        }
    }

    /// `first` was refused because other computers are missing from the roster.
    /// Read the removals queued behind it, which may name those computers, and
    /// try them together. An error leaves every valid one unacknowledged.
    async fn remove_with_queued<B: Inbox>(
        &self,
        first: B::Delivery,
        mut refusal: HandlerError,
        inbox: &mut B,
        deadline: Instant,
    ) -> Result<(), String> {
        let mut batch = vec![first];
        for _ in 0..MAX_QUEUED {
            let Ok(next) = tokio::time::timeout(QUEUED_WAIT, inbox.next()).await else {
                break;
            };
            let Some(item) = next? else {
                break;
            };
            if !is_device_removal(item.subject()) {
                discard_subject(item).await?;
                continue;
            }
            batch.push(item);
            let bodies: Vec<&[u8]> = batch.iter().map(Delivery::body).collect();
            let result = self.intake.remove_batch(&bodies, deadline).await;
            let Err(error) = result else {
                for item in batch {
                    item.ack().await?;
                }
                return Ok(());
            };
            if error.code == "record_invalid" {
                // The intake already decoded every earlier body, so the newest
                // one is malformed.
                if let Some(item) = batch.pop() {
                    discard_invalid(item, &error).await?;
                }
                continue;
            }
            let incomplete = error.code == MEMBERS_INCOMPLETE;
            refusal = error;
            if !incomplete {
                break;
            }
        }
        Err(retry_later(&refusal))
    }
}

async fn discard_subject(item: impl Delivery) -> Result<(), String> {
    tracing::warn!(subject = ?item.subject(), "discarding an unexpected device removal subject");
    item.term().await
}

async fn discard_invalid(item: impl Delivery, error: &HandlerError) -> Result<(), String> {
    tracing::warn!(
        message = error.message,
        "discarding an invalid device removal"
    );
    item.term().await
}

fn retry_later(error: &HandlerError) -> String {
    format!("{}: {}", error.code, error.message)
}

impl ProjectsHandler {
    #[cfg(not(test))]
    pub(super) fn start_device_removed(&self) {
        if self.health.origin.is_foreign() {
            return;
        }
        let Some(intake) = self.this.get().cloned() else {
            tracing::error!("device removal reader needs the served module handler");
            return;
        };
        let mut task = self.device_removed_task.lock().unwrap();
        if task.is_none() {
            let connector = SubcConnector::from_args(std::env::args_os().skip(1));
            let reachability = self.health.local_bus.clone();
            let wake = self.device_removed_wake.clone();
            let health = self.health.clone();
            *task = Some(tokio::spawn(async move {
                Worker { intake }
                    .run(&wake, health.hub.movement.changed(), || {
                        BusInbox::connect(&connector, &reachability)
                    })
                    .await;
            }));
        }
    }

    pub(super) async fn stop_device_removed(&self) {
        let task = self.device_removed_task.lock().unwrap().take();
        if let Some(task) = task {
            task.abort();
            let _ = task.await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::VecDeque,
        sync::{
            atomic::{AtomicBool, AtomicUsize, Ordering},
            Arc, Mutex,
        },
    };

    use cortexkit_bus_naming::AccountNames;

    use super::*;

    const REMOVED: &str = "callosum.device_removed.v1";

    #[derive(Clone, Debug, PartialEq, Eq)]
    enum Call {
        Remove(Vec<u8>),
        Ack,
        Term,
    }

    type Log = Arc<Mutex<Vec<Call>>>;

    fn subject(event: &str) -> EventSubject {
        AccountNames::derive("box_test")
            .unwrap()
            .parse_event_subject(&format!("ck.box_test.event.{event}"))
            .unwrap()
    }

    struct FakeDelivery(EventSubject, Vec<u8>, Log);

    #[async_trait]
    impl Delivery for FakeDelivery {
        fn subject(&self) -> &EventSubject {
            &self.0
        }

        fn body(&self) -> &[u8] {
            &self.1
        }

        async fn ack(self) -> Result<(), String> {
            self.2.lock().unwrap().push(Call::Ack);
            Ok(())
        }

        async fn term(self) -> Result<(), String> {
            self.2.lock().unwrap().push(Call::Term);
            Ok(())
        }
    }

    /// Delivers its events in order, then fails as a lost connection does.
    struct FakeInbox(VecDeque<FakeDelivery>);

    #[async_trait]
    impl Inbox for FakeInbox {
        type Delivery = FakeDelivery;

        async fn next(&mut self) -> Result<Option<FakeDelivery>, String> {
            self.0
                .pop_front()
                .map(Some)
                .ok_or_else(|| "bus lost".into())
        }
    }

    /// Keeps waiting once its events are read, as a connected bus does.
    struct IdleInbox(FakeInbox);

    #[async_trait]
    impl Inbox for IdleInbox {
        type Delivery = FakeDelivery;

        async fn next(&mut self) -> Result<Option<FakeDelivery>, String> {
            match self.0 .0.pop_front() {
                Some(item) => Ok(Some(item)),
                None => std::future::pending().await,
            }
        }
    }

    struct FakeIntake {
        ready: AtomicBool,
        replies: Mutex<VecDeque<Result<(), HandlerError>>>,
        log: Log,
    }

    #[async_trait]
    impl Intake for Arc<FakeIntake> {
        fn ready(&self) -> bool {
            self.ready.load(Ordering::SeqCst)
        }

        async fn remove_batch(&self, bodies: &[&[u8]], _: Instant) -> Result<(), HandlerError> {
            self.log.lock().unwrap().push(Call::Remove(bodies.concat()));
            self.replies.lock().unwrap().pop_front().unwrap()
        }
    }

    /// Replies answer the intake calls in order. Each body is one byte, the
    /// event's place in the queue, so a batch logs one byte per event.
    fn fixture(
        events: &[&str],
        replies: impl IntoIterator<Item = Result<(), HandlerError>>,
    ) -> (Worker<Arc<FakeIntake>>, FakeInbox, Log) {
        let log = Log::default();
        let inbox = events
            .iter()
            .zip(0u8..)
            .map(|(event, index)| FakeDelivery(subject(event), vec![index], log.clone()))
            .collect();
        let intake = Arc::new(FakeIntake {
            ready: AtomicBool::new(true),
            replies: Mutex::new(replies.into_iter().collect()),
            log: log.clone(),
        });
        (Worker { intake }, FakeInbox(inbox), log)
    }

    fn refused(code: &str) -> Result<(), HandlerError> {
        Err(HandlerError::new(code, "refused"))
    }

    #[tokio::test]
    async fn device_removed_acks_a_stored_removal() {
        let (worker, mut inbox, log) = fixture(&[REMOVED], [Ok(())]);
        worker.step(&mut inbox).await.unwrap();
        assert_eq!(*log.lock().unwrap(), [Call::Remove(vec![0]), Call::Ack]);
    }

    #[tokio::test]
    async fn device_removed_terms_an_invalid_body_and_unexpected_subjects() {
        let (worker, mut inbox, log) = fixture(&[REMOVED], [refused("record_invalid")]);
        worker.step(&mut inbox).await.unwrap();
        assert_eq!(*log.lock().unwrap(), [Call::Remove(vec![0]), Call::Term]);

        for event in [
            "cingulate.device_removed.v1",
            "callosum.device_added.v1",
            "callosum.device_removed.v2",
            "callosum.device_removed.v1.entorhinal",
        ] {
            let (worker, mut inbox, log) = fixture(&[event], []);
            worker.step(&mut inbox).await.unwrap();
            assert_eq!(*log.lock().unwrap(), [Call::Term], "{event}");
        }
    }

    #[tokio::test]
    async fn device_removed_acks_phones_and_its_own_removal_without_blocking_the_next() {
        for code in ["removal_box_unknown", "member_episode_invalid"] {
            let (worker, mut inbox, log) = fixture(&[REMOVED, REMOVED], [refused(code), Ok(())]);
            worker.step(&mut inbox).await.unwrap();
            worker.step(&mut inbox).await.unwrap();
            assert_eq!(
                *log.lock().unwrap(),
                [
                    Call::Remove(vec![0]),
                    Call::Ack,
                    Call::Remove(vec![1]),
                    Call::Ack
                ],
                "{code}"
            );
        }
    }

    #[tokio::test]
    async fn device_removed_leaves_a_transient_failure_for_redelivery() {
        for code in [
            "hub_not_ready",
            "hub_unavailable",
            "epoch_rotation_pending",
            "hub_membership_stale",
            "vault_unavailable",
        ] {
            let (worker, mut inbox, log) = fixture(&[REMOVED], [refused(code)]);
            let error = worker.step(&mut inbox).await.unwrap_err();
            assert!(error.contains(code), "{error}");
            assert_eq!(*log.lock().unwrap(), [Call::Remove(vec![0])], "{code}");
        }
    }

    #[tokio::test]
    async fn device_removed_hands_over_simultaneous_removals_together() {
        let replies = [refused(MEMBERS_INCOMPLETE), Ok(())];
        let (worker, mut inbox, log) = fixture(&[REMOVED, REMOVED], replies);
        worker.step(&mut inbox).await.unwrap();
        assert_eq!(
            *log.lock().unwrap(),
            [
                Call::Remove(vec![0]),
                Call::Remove(vec![0, 1]),
                Call::Ack,
                Call::Ack
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn device_removed_leaves_a_lone_incomplete_removal_for_redelivery() {
        let (worker, inbox, log) = fixture(&[REMOVED], [refused(MEMBERS_INCOMPLETE)]);
        let mut inbox = IdleInbox(inbox);
        let error = worker.step(&mut inbox).await.unwrap_err();
        assert!(error.contains(MEMBERS_INCOMPLETE), "{error}");
        assert_eq!(*log.lock().unwrap(), [Call::Remove(vec![0])]);
    }

    #[tokio::test]
    async fn device_removed_discards_only_the_bad_deliveries_queued_behind_a_removal() {
        let (worker, mut inbox, log) = fixture(
            &[REMOVED, "callosum.device_added.v1", REMOVED, REMOVED],
            [
                refused(MEMBERS_INCOMPLETE),
                refused("record_invalid"),
                Ok(()),
            ],
        );
        worker.step(&mut inbox).await.unwrap();
        assert_eq!(
            *log.lock().unwrap(),
            [
                Call::Remove(vec![0]),
                Call::Term,
                Call::Remove(vec![0, 2]),
                Call::Term,
                Call::Remove(vec![0, 3]),
                Call::Ack,
                Call::Ack
            ]
        );
    }

    #[tokio::test]
    async fn device_removed_stops_reading_the_queue_after_any_other_failure() {
        let replies = [refused(MEMBERS_INCOMPLETE), refused("hub_unavailable")];
        let (worker, mut inbox, log) = fixture(&[REMOVED, REMOVED, REMOVED], replies);
        let error = worker.step(&mut inbox).await.unwrap_err();
        assert!(error.contains("hub_unavailable"), "{error}");
        assert_eq!(
            *log.lock().unwrap(),
            [Call::Remove(vec![0]), Call::Remove(vec![0, 1])]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn device_removed_connects_only_once_the_hub_takes_removals() {
        let (worker, inbox, log) = fixture(&[REMOVED], [Ok(())]);
        let intake = worker.intake.clone();
        intake.ready.store(false, Ordering::SeqCst);
        let connects = Arc::new(AtomicUsize::new(0));
        let wake = Arc::new(Notify::new());
        let hub_changed = Arc::new(Notify::new());
        let task = tokio::spawn({
            let (connects, wake, hub_changed) =
                (connects.clone(), wake.clone(), hub_changed.clone());
            let mut inbox = Some(inbox);
            async move {
                worker
                    .run(&wake, &hub_changed, || {
                        connects.fetch_add(1, Ordering::SeqCst);
                        let inbox = inbox.take().ok_or_else(|| "bus down".to_owned());
                        async move { inbox }
                    })
                    .await;
            }
        });
        tokio::time::sleep(Duration::from_secs(600)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 0);
        assert!(log.lock().unwrap().is_empty());

        // The reader is now in its longest wait, which the wake cuts short.
        intake.ready.store(true, Ordering::SeqCst);
        wake.notify_one();
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 1);
        assert_eq!(*log.lock().unwrap(), [Call::Remove(vec![0]), Call::Ack]);
        task.abort();
        let _ = task.await;
    }

    #[tokio::test(start_paused = true)]
    async fn device_removed_pauses_during_join_and_wakes_immediately_on_hub_change() {
        let (worker, inbox, log) = fixture(&[REMOVED], [Ok(())]);
        let intake = worker.intake.clone();
        intake.ready.store(false, Ordering::SeqCst);
        let connects = Arc::new(AtomicUsize::new(0));
        let wake = Arc::new(Notify::new());
        let hub_changed = Arc::new(Notify::new());
        let task = tokio::spawn({
            let (connects, wake, hub_changed) =
                (connects.clone(), wake.clone(), hub_changed.clone());
            let mut inbox = Some(inbox);
            async move {
                worker
                    .run(&wake, &hub_changed, || {
                        connects.fetch_add(1, Ordering::SeqCst);
                        let inbox = inbox.take().ok_or_else(|| "bus down".to_owned());
                        async move { inbox }
                    })
                    .await;
            }
        });
        // Even across an hour of waiting and unrelated movement notifications,
        // no bus connection is opened while the hub cannot accept removals.
        tokio::time::sleep(Duration::from_secs(600)).await;
        hub_changed.notify_waiters();
        tokio::time::sleep(Duration::from_secs(3000)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 0);
        assert!(log.lock().unwrap().is_empty());

        // Once the join ends, `hub_changed` wakes the reader at once without
        // waiting out the backoff.
        intake.ready.store(true, Ordering::SeqCst);
        hub_changed.notify_waiters();
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 1);
        assert_eq!(*log.lock().unwrap(), [Call::Remove(vec![0]), Call::Ack]);
        task.abort();
        let _ = task.await;
    }

    #[tokio::test(start_paused = true)]
    async fn device_removed_does_not_reconnect_after_mid_delivery_join_refusal() {
        struct PausingIntake {
            ready: AtomicBool,
            replies: Mutex<VecDeque<Result<(), HandlerError>>>,
            log: Log,
        }

        #[async_trait]
        impl Intake for Arc<PausingIntake> {
            fn ready(&self) -> bool {
                self.ready.load(Ordering::SeqCst)
            }

            async fn remove_batch(&self, bodies: &[&[u8]], _: Instant) -> Result<(), HandlerError> {
                self.log.lock().unwrap().push(Call::Remove(bodies.concat()));
                let reply = self.replies.lock().unwrap().pop_front().unwrap();
                if reply.is_err() {
                    self.ready.store(false, Ordering::SeqCst);
                }
                reply
            }
        }

        let log = Log::default();
        let intake = Arc::new(PausingIntake {
            ready: AtomicBool::new(true),
            replies: Mutex::new(VecDeque::from([
                Err(HandlerError::new("hub_not_ready", "joining another hub")),
                Ok(()),
            ])),
            log: log.clone(),
        });
        let worker = Worker {
            intake: intake.clone(),
        };
        let connects = Arc::new(AtomicUsize::new(0));
        let wake = Arc::new(Notify::new());
        let hub_changed = Arc::new(Notify::new());
        let first_inbox = FakeInbox(VecDeque::from([FakeDelivery(
            subject(REMOVED),
            vec![0],
            log.clone(),
        )]));
        let second_inbox = FakeInbox(VecDeque::from([FakeDelivery(
            subject(REMOVED),
            vec![0],
            log.clone(),
        )]));
        let inboxes = Arc::new(Mutex::new(VecDeque::from([first_inbox, second_inbox])));
        let task = tokio::spawn({
            let (connects, wake, hub_changed, inboxes) = (
                connects.clone(),
                wake.clone(),
                hub_changed.clone(),
                inboxes.clone(),
            );
            async move {
                worker
                    .run(&wake, &hub_changed, || {
                        connects.fetch_add(1, Ordering::SeqCst);
                        let inbox = inboxes
                            .lock()
                            .unwrap()
                            .pop_front()
                            .ok_or_else(|| "no more inboxes".to_owned());
                        async move { inbox }
                    })
                    .await;
            }
        });
        tokio::time::sleep(Duration::from_secs(3600)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 1);
        assert_eq!(*log.lock().unwrap(), [Call::Remove(vec![0])]);

        intake.ready.store(true, Ordering::SeqCst);
        hub_changed.notify_waiters();
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 2);
        assert_eq!(
            *log.lock().unwrap(),
            [Call::Remove(vec![0]), Call::Remove(vec![0]), Call::Ack]
        );
        task.abort();
        let _ = task.await;
    }

    #[tokio::test]
    async fn device_removed_handler_takes_nothing_without_a_hub_epoch_controller() {
        let handler = Arc::new(ProjectsHandler::new().unwrap());
        let intake = Arc::downgrade(&handler);
        assert!(!intake.ready());
        let body: &[u8] = b"{}";
        let error = intake
            .remove_batch(&[body], Instant::now())
            .await
            .unwrap_err();
        assert_eq!(error.code, "hub_not_ready");
    }
}
