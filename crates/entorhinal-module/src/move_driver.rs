//! Machine-local move tasks. Remote calls never own a store handle or the writer.

use crate::{
    door_client::{CutItem, DoorClient},
    hub_moves::{NodeHoldEntry, Participant as AdvertisedParticipant},
    log_client::TransportError,
    move_receiver::{CutAccept, Receiver},
    move_source::Source,
    participant_client::{ClientError, ParticipantClient},
    participant_discovery::{Participant, ParticipantDiscovery},
    sessions::ProviderResolver,
    HandlerError, HealthGauges, ProjectsHandler,
};
use cortexkit_role_agent_data::{
    describe::DescribeReply,
    errors::{driver_action_for, DriverAction, ErrorBody, RefusalCode},
    Op, PROVIDES,
};
use entorhinal_core::{
    move_store::{AgentMove, MoveKind, MoveSide, MoveStep},
    RegistryError, RegistryStore,
};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex, Weak,
    },
    time::Duration,
};
use subc_control::{ModuleProtocol, SupervisorEntry};

pub(crate) const POLL: Duration = Duration::from_secs(30);

pub(crate) type SkippedStreams = BTreeMap<String, Vec<String>>;

pub(crate) fn skipped_streams(items: &[CutItem], skipped: &[String]) -> SkippedStreams {
    let mut streams = SkippedStreams::new();
    for item in items {
        if let Some(module) = item.stream.strip_prefix("reserved:") {
            if skipped
                .binary_search_by(|id| id.as_str().cmp(module))
                .is_ok()
            {
                streams
                    .entry(module.into())
                    .or_default()
                    .push(item.session_ref.clone());
            }
        }
    }
    for refs in streams.values_mut() {
        refs.sort_unstable();
    }
    streams
}

type Owner = (String, bool);
#[derive(Default)]
struct TaskOwners {
    active: HashSet<Owner>,
    tasks: HashMap<tokio::task::Id, Owner>,
    retry_at: HashMap<Owner, tokio::time::Instant>,
}

impl TaskOwners {
    /// The earliest deadline left after a pass that began at `pass`. Deadlines
    /// from before it are dropped: their move either got a task in that pass or
    /// no longer needs one, and keeping them would wake the driver at once.
    fn next_retry(&mut self, pass: tokio::time::Instant) -> Option<tokio::time::Instant> {
        self.retry_at.retain(|_, at| *at > pass);
        self.retry_at.values().min().copied()
    }

    fn acquire(&mut self, owner: Owner) -> bool {
        if self
            .retry_at
            .get(&owner)
            .is_some_and(|at| tokio::time::Instant::now() < *at)
        {
            return false;
        }
        self.active.insert(owner)
    }

    fn track(&mut self, task: tokio::task::AbortHandle, owner: Owner) {
        self.tasks.insert(task.id(), owner);
    }

    async fn joined(
        &mut self,
        worker: &Worker,
        result: Result<(tokio::task::Id, Owner), tokio::task::JoinError>,
    ) {
        let (id, failure) = match result {
            Ok((id, _)) => (id, None),
            Err(error) => (error.id(), Some(error.to_string())),
        };
        let Some(owner) = self.tasks.remove(&id) else {
            return;
        };
        self.active.remove(&owner);
        if let Some(error) = failure {
            worker
                .health
                .move_task_panics
                .fetch_add(1, Ordering::Relaxed);
            eprintln!("move task {} failed: {error}", owner.0);
            let mut delay = backoff(1);
            if let Ok(mut row) = worker.row(&owner.0).await {
                row.attempts = row.attempts.saturating_add(1);
                delay = backoff(row.attempts);
                row.hold = Some(
                    serde_json::json!({"code":"move_task_failed","error":error,"move_error":true,"cut_accept":owner.1}),
                );
                let _ = worker.save(&mut row, false).await;
            }
            // A panic must release ownership, but an immediate respawn could spin
            // on the same corrupted row. The deadline also applies to wakeups.
            self.retry_at
                .insert(owner, tokio::time::Instant::now() + delay);
        } else {
            self.retry_at.remove(&owner);
        }
    }
}

pub(crate) fn participant_action(op: &str, code: &str) -> Option<DriverAction> {
    Op::ALL
        .into_iter()
        .find(|candidate| candidate.method() == op)
        .and_then(
            |op| match driver_action_for(op, &RefusalCode::from_code(code)) {
                action @ (DriverAction::Abort
                | DriverAction::RetryWithinStep
                | DriverAction::RetryLater
                | DriverAction::RetryAfterOperator
                | DriverAction::Retry
                | DriverAction::TerminalForStep) => Some(action),
                // A newer action may cross a safety boundary; None makes callers
                // hold durably instead of guessing whether to abort or retry.
                _ => None,
            },
        )
}

pub(crate) fn digest_reason(code: &str, detail: Option<&serde_json::Value>) -> Option<String> {
    let mut body = ErrorBody::new(RefusalCode::from_code(code), "");
    body.detail = detail.cloned();
    body.digest_mismatch_detail().ok().flatten()?.reason
}

/// A peer refusal's diagnostic fields, boxed to keep `Result<_, Failure>` small.
pub(crate) struct PeerRefusal {
    /// The refusal's human-readable reason from the wire error body.
    pub(crate) message: Option<String>,
    /// The peer's detail when it is not otherwise retained in the failure.
    pub(crate) detail: Option<serde_json::Value>,
    pub(crate) op: Option<&'static str>,
}

impl PeerRefusal {
    pub(crate) fn hold_message(&self) -> Option<String> {
        const MAX_BYTES: usize = 512;
        let message = self.message.as_deref()?;
        let mut bounded = String::with_capacity(message.len().min(MAX_BYTES));
        for ch in message.chars() {
            // A hold can be displayed on a terminal; keep the text on one line.
            let ch = if ch.is_control() { ' ' } else { ch };
            if bounded.len() + ch.len_utf8() > MAX_BYTES {
                break;
            }
            bounded.push(ch);
        }
        Some(bounded)
    }
}

/// Writes one fleet-log line the first time a move's driver sees a given
/// refusal, so an operator can read why engram or a participant said no.
/// Retries of the same refusal repeat every backoff interval and would
/// otherwise flood the log, so a (peer, op, code) triple is logged once per
/// driver instance; a module restart logs it once more. The line carries only
/// identifiers and the peer's own message, never a request body or session
/// content.
#[derive(Default)]
pub(crate) struct RefusalLog {
    seen: HashSet<(String, String, String)>,
    /// The fields of every line this log wrote, so tests can check what was
    /// logged without a thread-local tracing subscriber: tracing caches each
    /// call site's interest process-wide, so under a parallel test run a
    /// scoped subscriber can miss events that another thread's default
    /// subscriber had already marked as uninteresting.
    #[cfg(test)]
    pub(crate) lines: Vec<String>,
}

#[cfg(test)]
tokio::task_local! {
    static REFUSAL_LINES: std::cell::RefCell<Vec<String>>;
}

impl RefusalLog {
    /// Collect the warning fields from every driver tick polled by this future.
    #[cfg(test)]
    pub(crate) async fn capture<F: std::future::Future>(future: F) -> (F::Output, Vec<String>) {
        REFUSAL_LINES
            .scope(Default::default(), async {
                let result = future.await;
                (result, REFUSAL_LINES.with(std::cell::RefCell::take))
            })
            .await
    }

    pub(crate) fn note(
        &mut self,
        cut: &str,
        peer: &str,
        op: &str,
        code: &str,
        message: Option<&str>,
    ) {
        if self.seen.insert((peer.into(), op.into(), code.into())) {
            #[cfg(test)]
            {
                let line = format!(
                    "cut={cut:?};peer={peer:?};op={op:?};code={code:?};message={:?};",
                    message.unwrap_or("")
                );
                let _ = REFUSAL_LINES.try_with(|lines| lines.borrow_mut().push(line.clone()));
                self.lines.push(line);
            }
            tracing::warn!(
                target: "move",
                cut,
                peer,
                op,
                code,
                message = message.unwrap_or(""),
                "move step refused"
            );
        }
    }
}

#[derive(Default)]
pub(crate) struct HoldLog {
    current: Option<(String, String, String, u64)>,
}

pub(crate) fn hold_module<'a>(op: &str, module: Option<&'a str>) -> &'a str {
    module.unwrap_or(if op.starts_with("cut.") {
        "engram"
    } else {
        "local"
    })
}

impl HoldLog {
    pub(crate) fn succeeded(&mut self, row: &AgentMove, op: &str, module: &str) {
        if self
            .current
            .as_ref()
            .is_some_and(|(held_op, held_module, _, _)| held_op == op && held_module == module)
        {
            self.cleared(row);
        }
    }

    pub(crate) fn held(
        &mut self,
        row: &AgentMove,
        op: &str,
        module: &str,
        code: &str,
        message: Option<&str>,
        detail: &serde_json::Value,
    ) {
        if let Some((old_op, old_module, old_code, attempts)) = &mut self.current {
            if old_op == op && old_module == module && old_code == code {
                *attempts = attempts.saturating_add(1);
                return;
            }
        }
        self.current = Some((op.into(), module.into(), code.into(), 1));
        let mut detail = detail.to_string();
        if detail.len() > 512 {
            let mut end = 512;
            while !detail.is_char_boundary(end) {
                end -= 1;
            }
            detail.truncate(end);
        }
        let message = PeerRefusal {
            message: message.map(str::to_owned),
            detail: None,
            op: None,
        }
        .hold_message()
        .unwrap_or_default();
        let side = match row.side {
            MoveSide::Source => "source",
            MoveSide::Receiver => "receiver",
        };
        #[cfg(test)]
        {
            let line = format!("WARN cut={};agent={};side={side};op={op};module={module};code={code};message={message};detail={detail};attempts=1", row.cut_id, row.agent_id);
            let _ = REFUSAL_LINES.try_with(|lines| lines.borrow_mut().push(line));
        }
        tracing::warn!(target: "move", cut_id = %row.cut_id, agent_id = %row.agent_id,
            side, op, module, code, message, detail, attempts = 1, "move held");
    }

    pub(crate) fn cleared(&mut self, row: &AgentMove) {
        let Some((op, module, code, attempts)) = self.current.take() else {
            return;
        };
        let side = match row.side {
            MoveSide::Source => "source",
            MoveSide::Receiver => "receiver",
        };
        #[cfg(test)]
        {
            let line = format!("INFO cut={};agent={};side={side};op={op};module={module};code={code};cleared after {attempts} attempts", row.cut_id, row.agent_id);
            let _ = REFUSAL_LINES.try_with(|lines| lines.borrow_mut().push(line));
        }
        tracing::info!(target: "move", cut_id = %row.cut_id, agent_id = %row.agent_id,
            side, op, module, code, attempts, "move hold cleared after {attempts} attempts");
    }
}

#[derive(Default)]
pub(crate) struct SqlOperations {
    count: AtomicUsize,
    idle: tokio::sync::Notify,
    pub(crate) recovery_changed: tokio::sync::Notify,
    pub(crate) recovery_pending: tokio::sync::Notify,
    pub(crate) recovery_writer: Arc<tokio::sync::Mutex<()>>,
    pub(crate) recovery_status: tokio::sync::Mutex<()>,
    pub(crate) recovery_maintenance: tokio::sync::Notify,
    #[cfg(test)]
    waiting: tokio::sync::Notify,
}

impl SqlOperations {
    fn begin(self: &Arc<Self>) -> SqlGuard {
        self.count.fetch_add(1, Ordering::AcqRel);
        SqlGuard(self.clone())
    }

    pub(crate) fn tracked<F, R>(self: &Arc<Self>, operation: F) -> impl FnOnce() -> R
    where
        F: FnOnce() -> R,
    {
        // Count queued work too: aborting its async caller cannot stop a blocking job.
        let guard = self.begin();
        move || {
            // Calling FnOnce consumes its captures, including store handles, before
            // the guard signals idle. A body-local guard would drop too early.
            let result = operation();
            drop(guard);
            result
        }
    }

    pub(crate) async fn wait(&self) {
        #[cfg(test)]
        self.waiting.notify_one();
        loop {
            let idle = self.idle.notified();
            tokio::pin!(idle);
            idle.as_mut().enable();
            if self.count.load(Ordering::Acquire) == 0 {
                return;
            }
            idle.await;
        }
    }
}

pub(crate) struct SqlGuard(Arc<SqlOperations>);

impl Drop for SqlGuard {
    fn drop(&mut self) {
        if self.0.count.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.idle.notify_waiters();
        }
    }
}

pub(crate) struct MoveDriver {
    stop: tokio::sync::oneshot::Sender<()>,
    task: tokio::task::JoinHandle<()>,
    sql: Arc<SqlOperations>,
}

/// Wakes move workers. Local wake-ups, sent after an operator action or after a
/// new move is admitted, use Notify's wake-one or wake-current-waiters behavior.
/// A hub replacement instead reaches every move worker independently,
/// including a worker in the middle of a poll: it must poll again after using
/// an old connection.
pub(crate) struct MoveWake {
    /// Monotonic local-wake generation so every `MoveSignals` subscriber sees
    /// every wake without one task stealing another's `Notify` permit.
    local: tokio::sync::watch::Sender<u64>,
    receiver_holds: tokio::sync::Notify,
    reconnect: tokio::sync::watch::Sender<u64>,
    hub: std::sync::Mutex<Option<Weak<crate::hub_residence::Residence>>>,
    /// Wakes the late-import task after a move writes waiting rows.
    pub(crate) waiting: tokio::sync::Notify,
    #[cfg(test)]
    passes: tokio::sync::watch::Sender<usize>,
    /// How many move tasks the driver has started.
    #[cfg(test)]
    started: tokio::sync::watch::Sender<usize>,
    /// Makes the first move task panic.
    #[cfg(test)]
    panic_first_task: std::sync::atomic::AtomicBool,
}

impl Default for MoveWake {
    fn default() -> Self {
        Self {
            local: tokio::sync::watch::channel(0).0,
            receiver_holds: tokio::sync::Notify::new(),
            reconnect: tokio::sync::watch::channel(0).0,
            hub: std::sync::Mutex::new(None),
            waiting: tokio::sync::Notify::new(),
            #[cfg(test)]
            passes: tokio::sync::watch::channel(0).0,
            #[cfg(test)]
            started: tokio::sync::watch::channel(0).0,
            #[cfg(test)]
            panic_first_task: Default::default(),
        }
    }
}

impl MoveWake {
    #[cfg(test)]
    fn task_started(&self) {
        self.started.send_modify(|started| *started += 1);
        if self.panic_first_task.swap(false, Ordering::Relaxed) {
            panic!("scripted move task panic");
        }
    }

    pub(crate) fn attach_hub(&self, hub: Option<&Arc<crate::hub_residence::Residence>>) {
        *self.hub.lock().unwrap() = hub.map(Arc::downgrade);
        self.receiver_holds_changed();
        self.hub_changed();
    }

    pub(crate) fn receiver_holds_changed(&self) {
        self.receiver_holds.notify_one();
    }

    pub(crate) fn hub_changed(&self) {
        self.reconnect
            .send_modify(|generation| *generation = generation.wrapping_add(1));
    }

    pub(crate) fn notify_one(&self) {
        self.local
            .send_modify(|generation| *generation = generation.wrapping_add(1));
    }

    pub(crate) fn notify_waiters(&self) {
        self.notify_one();
    }

    pub(crate) fn subscribe(self: &Arc<Self>) -> MoveSignals {
        let mut local = self.local.subscribe();
        let _ = *local.borrow_and_update();
        let mut reconnect = self.reconnect.subscribe();
        let handled = *reconnect.borrow_and_update();
        MoveSignals {
            #[cfg(test)]
            wake: self.clone(),
            local,
            reconnect,
            handled,
        }
    }
}

pub(crate) struct MoveSignals {
    #[cfg(test)]
    wake: Arc<MoveWake>,
    local: tokio::sync::watch::Receiver<u64>,
    reconnect: tokio::sync::watch::Receiver<u64>,
    /// The hub generation when a wake-up was last handled.
    handled: u64,
}

impl MoveSignals {
    pub(crate) async fn notified(&mut self) {
        tokio::select! {
            _ = self.local.changed() => {},
            _ = self.reconnect.changed() => {},
        }
    }

    pub(crate) fn handled(&mut self) {
        self.take_hub_change();
    }

    /// Like [`Self::handled`], and also returns whether the hub changed since
    /// the previous call of either.
    pub(crate) fn take_hub_change(&mut self) -> bool {
        // Mark the latest local and reconnect generations before polling, even
        // if a timer or another signal selected the poll. A wake arriving while
        // the poll runs then leaves a newer, unseen generation for the next
        // notified() call instead of being dropped.
        let _ = *self.local.borrow_and_update();
        let generation = *self.reconnect.borrow_and_update();
        std::mem::replace(&mut self.handled, generation) != generation
    }

    #[cfg(test)]
    pub(crate) fn hub_generation(&self) -> u64 {
        *self.reconnect.borrow()
    }

    #[cfg(test)]
    pub(crate) fn finished(&self) {
        self.wake.passes.send_modify(|passes| *passes += 1);
    }
}

#[derive(Clone)]
pub(crate) struct Worker {
    pub(crate) store: Weak<Mutex<Option<RegistryStore>>>,
    pub(crate) sql_operations: Arc<SqlOperations>,
    pub(crate) door: DoorClient,
    pub(crate) discovery: Arc<dyn ParticipantDiscovery>,
    pub(crate) health: Arc<HealthGauges>,
    pub(crate) clock: fn() -> i64,
    pub(crate) wake: Arc<MoveWake>,
}

impl Worker {
    pub(crate) fn hub(&self) -> Option<Arc<crate::hub_residence::Residence>> {
        self.wake
            .hub
            .lock()
            .unwrap()
            .as_ref()
            .and_then(Weak::upgrade)
    }

    pub(crate) async fn sql<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&RegistryStore) -> Result<T, RegistryError> + Send + 'static,
    ) -> Result<T, HandlerError> {
        let slot = self.store.clone();
        tokio::task::spawn_blocking(self.sql_operations.tracked(move || {
            let store = slot
                .upgrade()
                .and_then(|slot| slot.lock().unwrap().clone())
                .ok_or_else(|| HandlerError::new("storage_unavailable", "move store is gone"))?;
            operation(&store).map_err(HandlerError::from)
        }))
        .await
        .map_err(|e| HandlerError::new("storage_error", e.to_string()))?
    }

    pub(crate) async fn row(&self, cut: &str) -> Result<AgentMove, HandlerError> {
        let cut = cut.to_owned();
        self.sql(move |s| s.agent_move(&cut))
            .await?
            .ok_or_else(|| HandlerError::new("invalid_state", "move row is gone"))
    }

    pub(crate) async fn consume_abort_retry(&self, cut: &str) -> Result<bool, HandlerError> {
        let cut = cut.to_owned();
        self.sql(move |store| store.consume_move_abort_retry(&cut))
            .await
    }

    /// Serialize checkpoints with local operator edits in the fenced writer,
    /// without waiting for journal catch-up's shared writer lock.
    pub(crate) async fn save(
        &self,
        row: &mut AgentMove,
        clear_abort: bool,
    ) -> Result<(), HandlerError> {
        let mut next = row.clone();
        next.updated_at_ms = (self.clock)();
        if clear_abort {
            next.abort_requested = None;
        }
        let saved = self
            .sql(move |s| s.checkpoint_agent_move(&next, clear_abort))
            .await?;
        if saved.side == MoveSide::Receiver && saved.kind.is_none() {
            self.wake.receiver_holds_changed();
        }
        *row = saved;
        self.gauges().await
    }

    pub(crate) async fn gauges(&self) -> Result<(), HandlerError> {
        let rows = self.sql(RegistryStore::list_agent_moves).await?;
        self.health.moves_open.store(
            rows.iter().filter(|r| !r.step.is_terminal()).count() as u64,
            Ordering::Relaxed,
        );
        self.health.cut_releases_pending.store(
            rows.iter()
                .filter(|row| row.plan["_cut_release"]["state"] == "pending")
                .count() as u64,
            Ordering::Relaxed,
        );
        // Health reports moves that still need attention. A finished or aborted
        // move keeps its retry diagnostics for `agent.where`, but they must not
        // leave the module degraded forever. A pending cut acceptance or a held
        // error still counts after the move's last step.
        let errors = rows
            .iter()
            .map(|r| {
                let diagnostics = if r.step.is_terminal() {
                    0
                } else {
                    ["_source", "_receiver"]
                        .iter()
                        .map(|key| {
                            r.plan
                                .get(key)
                                .and_then(|s| s.get("errors"))
                                .and_then(serde_json::Value::as_array)
                                .map_or(0, Vec::len)
                        })
                        .sum::<usize>()
                };
                diagnostics
                    + usize::from(
                        r.cut_accept
                            .as_ref()
                            .is_some_and(|v| v["state"] != "accepted"),
                    )
                    + usize::from(r.hold.as_ref().is_some_and(|v| v["move_error"] == true))
            })
            .sum::<usize>();
        self.health
            .move_errors
            .store(errors as u64, Ordering::Relaxed);
        Ok(())
    }
}

impl ProjectsHandler {
    pub(crate) fn start_move_driver(&self) {
        if self.health.origin.is_foreign() || self.health.fence.is_active() {
            return;
        }
        let mut task = self.move_driver_task.lock().unwrap();
        if task.is_some() {
            return;
        }
        let sql = Arc::new(SqlOperations::default());
        let worker = Worker {
            store: Arc::downgrade(&self.store),
            sql_operations: sql.clone(),
            door: self.door_client.clone(),
            discovery: self.participant_discovery.clone(),
            health: self.health.clone(),
            clock: self.clock,
            wake: self.move_wake.clone(),
        };
        let liveness = self.liveness.clone();
        let commits = self.commits.clone();
        let catalog = self.provider_resolver.catalog_changes();
        let providers = Arc::downgrade(&self.provider_resolver);
        let mut signals = self.move_wake.subscribe();
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let driver = tokio::spawn(async move {
            // Dropping the task set also cancels cleanup if the driver unwinds,
            // so restarting the driver cannot leave an older releaser running.
            let mut releaser = tokio::task::JoinSet::new();
            releaser.spawn(crate::cut_release::run(worker.clone()));
            releaser.spawn(crate::late_import::run(
                worker.clone(),
                catalog.clone(),
                commits.clone(),
            ));
            releaser.spawn(advertise_nodes(worker.clone(), commits, catalog, providers));
            releaser.spawn(publish_receiver_holds(worker.clone()));
            releaser.spawn(reap_moves(worker.clone()));
            let mut owners = TaskOwners::default();
            let mut tasks = tokio::task::JoinSet::new();
            let poll = async {
                // When to poll again if nothing signals before then.
                let mut retry: Option<tokio::time::Instant> = None;
                let mut failed_polls = 0;
                loop {
                    tokio::select! {
                        _ = signals.notified() => {},
                        Some(result) = tasks.join_next_with_id(), if !tasks.is_empty() => {
                            owners.joined(&worker, result).await;
                        }
                        _ = tokio::time::sleep_until(
                            retry.unwrap_or_else(tokio::time::Instant::now),
                        ), if retry.is_some() => {},
                    }
                    retry = None;
                    signals.handled();
                    let pass = tokio::time::Instant::now();
                    if worker.store.upgrade().is_none() {
                        break;
                    }
                    if !worker
                        .store
                        .upgrade()
                        .and_then(|slot| slot.lock().unwrap().clone())
                        .is_some_and(|store| !store.is_foreign())
                    {
                        continue;
                    }
                    let mut failed = false;
                    if let Some(hub) = worker.hub() {
                        failed = crate::move_receiver::poll_hub(&worker, &hub).await.is_err();
                    }
                    let Ok(rows) = worker.sql(RegistryStore::list_open_agent_moves).await else {
                        failed_polls += 1;
                        retry = Some(tokio::time::Instant::now() + backoff(failed_polls));
                        continue;
                    };
                    let _ = worker.gauges().await;
                    for row in rows {
                        let owner = (row.cut_id.clone(), false);
                        if owners.acquire(owner.clone()) {
                            let worker = worker.clone();
                            let liveness = liveness.clone();
                            let task = tasks.spawn(async move {
                                #[cfg(test)]
                                worker.wake.task_started();
                                let cut = row.cut_id;
                                match (row.kind, row.side) {
                                    (None, MoveSide::Source) => {
                                        Source::new(worker, cut.clone()).run().await
                                    }
                                    (None, MoveSide::Receiver) | (Some(MoveKind::Restore), _) => {
                                        Receiver::new(worker, cut.clone(), liveness).run().await
                                    }
                                    (Some(MoveKind::Archive), _) => {
                                        if row.step == MoveStep::WaitingForTurn {
                                            crate::archive_ops::run_wait(
                                                worker.clone(),
                                                &cut,
                                                liveness,
                                            )
                                            .await;
                                        }
                                        Source::new(worker, cut.clone()).run().await;
                                    }
                                }
                                (cut, false)
                            });
                            owners.track(task, owner);
                        }
                    }
                    match worker.sql(RegistryStore::list_pending_cut_accepts).await {
                        Ok(rows) => {
                            for row in rows {
                                let owner = (row.cut_id.clone(), true);
                                if owners.acquire(owner.clone()) {
                                    let worker = worker.clone();
                                    let task = tasks.spawn(async move {
                                        let cut = row.cut_id;
                                        CutAccept::new(worker, cut.clone()).run().await;
                                        (cut, true)
                                    });
                                    owners.track(task, owner);
                                }
                            }
                        }
                        Err(_) => failed = true,
                    }
                    failed_polls = if failed { failed_polls + 1 } else { 0 };
                    retry = owners
                        .next_retry(pass)
                        .into_iter()
                        .chain(failed.then(|| tokio::time::Instant::now() + backoff(failed_polls)))
                        .min();
                    #[cfg(test)]
                    signals.finished();
                }
            };
            tokio::select! {
                _ = stopped => {},
                _ = poll => {},
            }
            tasks.shutdown().await;
            releaser.shutdown().await;
        });
        *task = Some(MoveDriver {
            stop,
            task: driver,
            sql,
        });
    }

    pub(crate) async fn stop_move_driver(&self) {
        let driver = self.move_driver_task.lock().unwrap().take();
        if let Some(driver) = driver {
            let _ = driver.stop.send(());
            let _ = driver.task.await;
            // Draining async tasks does not release stores held by spawn_blocking work.
            driver.sql.wait().await;
        }
    }
}

pub(super) async fn publish_receiver_holds(worker: Worker) {
    loop {
        if worker.store.upgrade().is_none() {
            return;
        }
        if let Some(hub) = worker.hub() {
            if let Ok(rows) = worker.sql(RegistryStore::list_open_agent_moves).await {
                let now_ms = (worker.clock)();
                let holds = rows
                    .into_iter()
                    .filter(|row| row.side == MoveSide::Receiver && row.kind.is_none())
                    .filter_map(|row| {
                        let entry = NodeHoldEntry::from_checkpoint(row.hold.as_ref()?, now_ms)?;
                        Some((row.cut_id, entry))
                    })
                    .collect();
                // This advisory write is independent of checkpointing. The timer
                // refreshes long-lived holds and retries after a failed hub write.
                if let Err(error) = hub.publish_node_holds(holds, now_ms).await {
                    tracing::debug!(code = error.code, "could not publish receiver holds");
                }
            }
        }
        tokio::select! {
            _ = worker.wake.receiver_holds.notified() => {},
            _ = tokio::time::sleep(POLL) => {},
        }
    }
}

/// How long the last verified declarations are advertised before they are read
/// again although nothing reported a change, while the daemon announces catalog
/// changes.
const DISCOVERY_HEARTBEAT: Duration = Duration::from_secs(10 * 60);
/// The same limit while the daemon's announcements aren't available.
const DISCOVERY_WITHOUT_NOTICES: Duration = Duration::from_secs(60);

/// Whether the daemon has announced a catalog generation and the watch that
/// delivers its announcements is live, so that later changes will be announced
/// too. The last generation stays readable after the watch is lost.
fn catalog_announced(
    catalog: &Option<tokio::sync::watch::Receiver<Option<u64>>>,
    providers: &Weak<dyn ProviderResolver>,
) -> bool {
    catalog
        .as_ref()
        .is_some_and(|changes| changes.borrow().is_some())
        && providers
            .upgrade()
            .is_some_and(|providers| providers.cache_health().watch_live)
}

/// Completes when the daemon announces a different catalog generation.
async fn catalog_changed(catalog: &mut Option<tokio::sync::watch::Receiver<Option<u64>>>) {
    loop {
        match catalog {
            Some(changes) => {
                if changes.changed().await.is_ok() {
                    return;
                }
                *catalog = None;
            }
            None => std::future::pending().await,
        }
    }
}

/// Keeps this computer's node record current. Commits and the short interval
/// only publish the install readiness read from this store. Asking the daemon
/// for its catalog and every participant for its description is far more
/// expensive, so that happens only after a change in the daemon's catalog, a
/// new hub connection or a newly opened move, or when a read failed or grew old.
async fn advertise_nodes(
    worker: Worker,
    commits: Arc<tokio::sync::Notify>,
    mut catalog: Option<tokio::sync::watch::Receiver<Option<u64>>>,
    providers: Weak<dyn ProviderResolver>,
) {
    let mut interval = tokio::time::interval(Duration::from_secs(15));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut hub = worker.wake.reconnect.subscribe();
    let mut announced = catalog_announced(&catalog, &providers);
    let mut open_moves = 0;
    let mut advertisement = NodeAdvertisement::default();
    let changed = commits.notified();
    tokio::pin!(changed);
    changed.as_mut().enable();
    loop {
        tokio::select! {
            _ = interval.tick() => {},
            _ = &mut changed => {},
            _ = catalog_changed(&mut catalog) => advertisement.request_discovery(),
            Ok(()) = hub.changed() => advertisement.request_discovery(),
        }
        changed.set(commits.notified());
        changed.as_mut().enable();
        // Neither the daemon's first announcement nor losing or regaining the
        // watch is reported as a change, but the catalog may have changed
        // unannounced around each of them.
        let now_announced = catalog_announced(&catalog, &providers);
        if now_announced != std::mem::replace(&mut announced, now_announced) {
            advertisement.request_discovery();
        }
        let open = worker.health.moves_open.load(Ordering::Relaxed);
        if open > std::mem::replace(&mut open_moves, open) {
            advertisement.request_discovery();
        }
        let _ = refresh_due_node(&worker, &mut advertisement, announced).await;
    }
}

/// Reads the participants again only when that is due; otherwise republishes the
/// last verified declarations with the install readiness in this store.
pub(crate) async fn refresh_due_node(
    worker: &Worker,
    advertisement: &mut NodeAdvertisement,
    announced: bool,
) -> Result<(), HandlerError> {
    if advertisement.discovery_due(tokio::time::Instant::now()) {
        if worker.hub().is_none() {
            return Ok(());
        }
        let result = refresh_node(worker, advertisement).await;
        advertisement.schedule_discovery(tokio::time::Instant::now(), announced);
        return result;
    }
    let Some(hub) = worker.hub() else {
        return Ok(());
    };
    let result = if advertisement.initialized {
        advertisement.publish(&hub).await
    } else {
        hub.refresh_node_readiness().await
    };
    advertisement.report(result)
}

pub(crate) async fn refresh_node(
    worker: &Worker,
    advertisement: &mut NodeAdvertisement,
) -> Result<(), HandlerError> {
    let Some(hub) = worker.hub() else {
        return Ok(());
    };
    let result = refresh_node_inner(worker, advertisement, &hub).await;
    advertisement.report(result)
}

async fn refresh_node_inner(
    worker: &Worker,
    advertisement: &mut NodeAdvertisement,
    hub: &crate::hub_residence::Residence,
) -> Result<(), HandlerError> {
    let discovered = advertisement.discover(worker.discovery.as_ref()).await;
    worker
        .health
        .move_discovery_no_descriptions
        .store(!matches!(&discovered, Ok((_, true))), Ordering::Relaxed);
    let failure = discovered.as_ref().err();
    if advertisement.discovery_failure.as_ref() != failure {
        if let Some(issue) = failure {
            tracing::warn!(target: "move_driver", operation = issue.reason, detail = ?issue.detail,
                "could not read daemon inventory for node advertisement");
        }
        advertisement.discovery_failure = failure.cloned();
    }
    let Ok((present, _)) = discovered else {
        return hub.refresh_node_readiness().await;
    };
    if !advertisement.initialized {
        // This worker starts without descriptions. A watched self record can
        // supply the last declarations for modules that are still present but
        // could not answer this pass. Never revive removed modules from it.
        if present
            .iter()
            .any(|m| !advertisement.participants.contains_key(m))
        {
            if let Some(previous) = hub.watched_own_node().await? {
                for p in previous
                    .participants
                    .into_iter()
                    .filter(|p| present.contains(&p.module))
                {
                    advertisement
                        .participants
                        .entry(p.module.clone())
                        .or_insert(p);
                }
            }
        }
        advertisement.initialized = true;
    }
    advertisement.publish(hub).await
}

/// Last verified declarations for the node record only. Live discovery must
/// recheck running registrations and open its own routes.
#[derive(Default)]
pub(crate) struct NodeAdvertisement {
    participants: BTreeMap<String, AdvertisedParticipant>,
    invalid_formats: InvalidFormats,
    engram_hub_cuts: bool,
    initialized: bool,
    skips: BTreeMap<String, DiscoveryIssue>,
    discovery_failure: Option<DiscoveryIssue>,
    publish_failure: Option<(String, String)>,
    /// When to read the participants again. `None` means at the next pass.
    discover_at: Option<tokio::time::Instant>,
    /// Consecutive reads that some participant or the daemon left incomplete.
    incomplete_reads: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct DiscoveryIssue {
    reason: &'static str,
    detail: Option<String>,
}

impl DiscoveryIssue {
    fn advertisement_log_level(&self) -> tracing::Level {
        match self.reason {
            "catalog_missing_capability" | "missing_from_supervisor" => tracing::Level::DEBUG,
            _ => tracing::Level::WARN,
        }
    }

    /// Whether the module may become readable without the daemon announcing a
    /// change in its catalog.
    fn may_clear_unannounced(&self) -> bool {
        matches!(self.reason, "catalog_not_ready" | "catalog_transitioning")
            || self.reason.starts_with("route_open_")
            || self.reason.starts_with("describe_")
    }

    fn new(reason: &'static str) -> Self {
        Self {
            reason,
            detail: None,
        }
    }

    fn with_detail(reason: &'static str, detail: impl Into<String>) -> Self {
        Self {
            reason,
            detail: Some(detail.into()),
        }
    }

    fn inventory(operation: &'static str, error: TransportError) -> Self {
        let detail = match error {
            TransportError::Refusal { code, .. } => code,
            TransportError::Unavailable => "unavailable".into(),
            TransportError::NoReply => "no_reply".into(),
        };
        Self::with_detail(operation, detail)
    }

    fn route(error: TransportError) -> Self {
        match error {
            TransportError::Refusal { code, .. } => Self::with_detail("route_open_refused", code),
            TransportError::Unavailable => Self::new("route_open_unavailable"),
            TransportError::NoReply => Self::new("route_open_no_reply"),
        }
    }

    fn describe(error: ClientError) -> Self {
        match error {
            ClientError::Refused(r) => Self::with_detail("describe_refused", r.code),
            ClientError::ContractViolation { code, .. } => {
                Self::with_detail("describe_contract_violation", code)
            }
            ClientError::OutcomeUnknown => Self::new("describe_outcome_unknown"),
            ClientError::InvalidReply(_) => Self::new("describe_invalid_reply"),
        }
    }
}

fn supervisor_skip(entry: Option<&SupervisorEntry>) -> Option<DiscoveryIssue> {
    let reason = match entry {
        None => "missing_from_supervisor",
        Some(entry) if !entry.enabled => "supervisor_disabled",
        Some(entry) if entry.protocol != ModuleProtocol::Subc => "supervisor_protocol_none",
        Some(_) => return None,
    };
    Some(DiscoveryIssue::new(reason))
}

impl NodeAdvertisement {
    pub(crate) fn request_discovery(&mut self) {
        self.discover_at = None;
    }

    fn discovery_due(&self, now: tokio::time::Instant) -> bool {
        self.discover_at.is_none_or(|at| at <= now)
    }

    /// Choose when to read the participants again. A module that was starting
    /// or gave no usable answer is asked again soon, but less and less often,
    /// so one that keeps failing doesn't bring back constant catalog reads.
    fn schedule_discovery(&mut self, now: tokio::time::Instant, announced: bool) {
        let complete = self.initialized
            && self.discovery_failure.is_none()
            && !self
                .skips
                .values()
                .any(DiscoveryIssue::may_clear_unannounced);
        let delay = if complete {
            self.incomplete_reads = 0;
            if announced {
                DISCOVERY_HEARTBEAT
            } else {
                DISCOVERY_WITHOUT_NOTICES
            }
        } else {
            self.incomplete_reads = self.incomplete_reads.saturating_add(1);
            // 8 seconds at first, doubling up to five minutes.
            backoff(self.incomplete_reads.saturating_add(3))
        };
        self.discover_at = Some(now + delay);
    }

    async fn publish(&self, hub: &crate::hub_residence::Residence) -> Result<(), HandlerError> {
        hub.advertise_node(
            self.participants.values().cloned().collect(),
            self.engram_hub_cuts,
        )
        .await
    }

    /// Logs a publish failure once, when it first appears or changes.
    fn report(&mut self, result: Result<(), HandlerError>) -> Result<(), HandlerError> {
        let failure = result
            .as_ref()
            .err()
            .map(|e| (e.code.clone(), e.message.clone()));
        if self.publish_failure != failure {
            if let Some((code, message)) = &failure {
                tracing::warn!(target: "move_driver", %code, %message, "could not publish node advertisement");
            }
            self.publish_failure = failure;
        }
        result
    }

    async fn discover(
        &mut self,
        daemon: &dyn ParticipantDiscovery,
    ) -> Result<(HashSet<String>, bool), DiscoveryIssue> {
        let supervisor = daemon
            .supervisor_list()
            .await
            .map_err(|error| DiscoveryIssue::inventory("supervisor.list", error))?;
        let catalog =
            tokio::time::timeout(crate::catch_up::READ_DEADLINE, daemon.installed_catalog())
                .await
                .map_err(|_| DiscoveryIssue::with_detail("catalog.list", "timeout"))?
                .map_err(|error| DiscoveryIssue::inventory("catalog.list", error))?;
        let configured: HashMap<_, _> = supervisor
            .modules
            .iter()
            .map(|entry| (entry.module_id.as_str(), entry))
            .collect();
        let mut present = HashSet::new();
        let mut catalogued = HashSet::new();
        let mut skips = BTreeMap::new();
        let mut described = false;
        for entry in &catalog.modules {
            let module = entry.module_id.as_str();
            catalogued.insert(module);
            if let Some(issue) = supervisor_skip(configured.get(module).copied()) {
                skips.insert(module.into(), issue);
                continue;
            }
            if !entry.is_present() {
                skips.insert(
                    module.into(),
                    DiscoveryIssue::with_detail(
                        "catalog_not_running",
                        format!("{:?}", entry.state),
                    ),
                );
                continue;
            }
            // Present but not yet running: starting or restarting.
            if !entry.is_running() {
                present.insert(module.to_owned());
                skips.insert(
                    module.into(),
                    DiscoveryIssue::with_detail(
                        "catalog_transitioning",
                        format!("{:?}", entry.state),
                    ),
                );
                continue;
            }
            if !entry
                .capabilities
                .as_ref()
                .is_some_and(|caps| caps.provides.iter().any(|cap| cap == PROVIDES))
            {
                skips.insert(
                    module.into(),
                    DiscoveryIssue::with_detail("catalog_missing_capability", PROVIDES),
                );
                continue;
            }
            present.insert(module.to_owned());
            // A live module that cannot answer describe yet must not prevent
            // updates or removals for the other modules.
            if !entry.ready {
                skips.insert(module.into(), DiscoveryIssue::new("catalog_not_ready"));
                continue;
            }
            let transport = match daemon.open_participant(module).await {
                Ok(transport) => transport,
                Err(error) => {
                    skips.insert(module.into(), DiscoveryIssue::route(error));
                    continue;
                }
            };
            let client = ParticipantClient::new(&Participant {
                module_id: module.into(),
                transport,
            });
            match client.describe().await {
                Ok(description) => {
                    let participant = advertised_participant(
                        client.module_id,
                        description,
                        &mut self.invalid_formats,
                    );
                    self.participants.insert(module.into(), participant);
                    described = true;
                }
                Err(error) => {
                    skips.insert(module.into(), DiscoveryIssue::describe(error));
                }
            }
        }
        for (module, entry) in configured {
            if !catalogued.contains(module) {
                skips.insert(
                    module.into(),
                    supervisor_skip(Some(entry))
                        .unwrap_or_else(|| DiscoveryIssue::new("missing_from_catalog")),
                );
            }
        }
        if self.skips != skips {
            for (module, issue) in &skips {
                if self.skips.get(module) != Some(issue) {
                    match issue.advertisement_log_level() {
                        tracing::Level::DEBUG => {
                            tracing::debug!(target: "move_driver", %module, reason = %issue.reason, detail = ?issue.detail,
                            "skipped participant during node advertisement discovery")
                        }
                        _ => {
                            tracing::warn!(target: "move_driver", %module, reason = %issue.reason, detail = ?issue.detail,
                            "skipped participant during node advertisement discovery")
                        }
                    }
                }
            }
            tracing::debug!(target: "move_driver", ?skips, "node advertisement discovery skips");
            self.skips = skips;
        }
        self.participants
            .retain(|module, _| present.contains(module.as_str()));
        self.invalid_formats
            .retain(|module, _| present.contains(module.as_str()));
        self.engram_hub_cuts =
            crate::hub_switch::advertised_hub_cuts(&catalog, self.engram_hub_cuts);
        Ok((present, described))
    }
}

/// The last out-of-limits `formats` declaration each module made, kept so its
/// warning is logged once per declaration rather than on every discovery.
pub(crate) type InvalidFormats = HashMap<String, crate::hub_moves::Formats>;

/// Builds one participant's entry in this computer's `node.<box>` hub record
/// from its `describe` reply.
///
/// Every reader refuses a whole node record when any participant's `formats`
/// break the record's limits, so a participant whose declared formats would
/// break them is advertised without formats. A participant is described again
/// each time discovery is due, so the warning naming the module is logged only
/// when its bad declaration first appears or changes; `invalid_formats`
/// remembers the last one. A valid or absent declaration forgets the module, so
/// a later bad one warns again. The rest of the record, and every other
/// participant's formats, still publish.
pub(crate) fn advertised_participant(
    module: String,
    description: DescribeReply,
    invalid_formats: &mut InvalidFormats,
) -> crate::hub_moves::Participant {
    let mut ref_kinds = description.ref_kinds;
    ref_kinds.sort();
    ref_kinds.dedup();
    let formats = description.formats.map(crate::hub_moves::Formats::from);
    let formats = match formats {
        Some(formats) if !formats.valid() => {
            if invalid_formats.get(&module) != Some(&formats) {
                tracing::warn!(
                    target: "move_driver",
                    module = %module,
                    "participant declared formats beyond the node record's limits; advertising it without formats"
                );
                invalid_formats.insert(module.clone(), formats);
            }
            None
        }
        formats => {
            invalid_formats.remove(&module);
            formats
        }
    };
    crate::hub_moves::Participant {
        module,
        ref_kinds,
        optional: description.optional,
        formats,
    }
}

async fn reap_moves(worker: Worker) {
    let mut interval = tokio::time::interval(Duration::from_secs(60));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        interval.tick().await;
        let Some(hub) = worker.hub() else {
            continue;
        };
        for seen in hub
            .watched_moves()
            .await
            .into_iter()
            .filter(|seen| seen.body.state.terminal())
        {
            let source_done = if seen.body.source == hub.move_box() {
                let cut = seen.body.cut_id.clone();
                worker
                    .sql(move |s| s.agent_move(&cut))
                    .await
                    .is_ok_and(|row| row.is_none_or(|row| row.step.is_terminal()))
            } else {
                false
            };
            let _ = hub.reap_move(&seen, source_done, (worker.clock)()).await;
        }
    }
}

/// How long a participant may keep answering that a cut is not readable yet
/// before the driver stops retrying. The cut has already been taken over by
/// then, so a longer wait means its ID is wrong or its data will never arrive.
pub(crate) const CUT_NOT_READY_DEADLINE_MS: i64 = 15 * 60 * 1000;
pub(crate) const CUT_NOT_READY_NOTE: &str = "cut was not ready within 15 minutes";

/// Whether a participant's refusal says it cannot read the cut yet.
/// `cut_import_pending` is Backup and Restore's own code for the same wait,
/// which a participant may pass on unchanged.
pub(crate) fn cut_not_ready(code: &str) -> bool {
    matches!(code, "cut_not_ready" | "cut_import_pending")
}

/// Whether a wait that began at `since` has lasted until the deadline.
pub(crate) fn cut_wait_expired(since: i64, now: i64) -> bool {
    now.saturating_sub(since) >= CUT_NOT_READY_DEADLINE_MS
}

/// Whether a move held with this code is waiting for the hub connection or for
/// this computer's view of the hub to catch up. Such a hold can end as soon as
/// the hub is ready again, so its retry must not sleep through that.
pub(crate) fn waits_for_hub(code: &str) -> bool {
    matches!(
        code,
        "hub_not_ready"
            | "hub_unavailable"
            | "hub_membership_stale"
            | "hub_bucket_reset"
            | "hub_write_unsettled"
    )
}

/// Remembers that the hub may have come back while a move was sleeping until
/// its next retry.
#[derive(Default)]
pub(crate) struct HubReady {
    pending: bool,
}

impl HubReady {
    pub(crate) fn note(&mut self) {
        self.pending = true;
    }

    /// Whether to retry now a move whose last failure had this code, instead
    /// of waiting for its deadline. A change that arrives before the hub is
    /// ready stays pending: retrying then would only fail again.
    pub(crate) fn ends_wait(&mut self, worker: &Worker, code: Option<&str>) -> bool {
        if !self.pending || !worker.hub().is_some_and(|hub| hub.ready()) {
            return false;
        }
        self.pending = false;
        code.is_some_and(waits_for_hub)
    }
}

/// The longest delay `backoff` gives.
const MAX_BACKOFF_SECS: u64 = 300;

pub(crate) fn backoff(attempts: i64) -> Duration {
    Duration::from_secs(
        1u64.checked_shl(attempts.saturating_sub(1).clamp(0, 9) as u32)
            .unwrap_or(MAX_BACKOFF_SECS)
            .min(MAX_BACKOFF_SECS),
    )
}

/// How long a move still waits for a saved wall-clock retry deadline, or `None`
/// when it can run now. A deadline further away than any backoff was saved
/// before the computer's clock was set back, so it no longer means anything.
pub(crate) fn retry_wait(now: i64, retry_at_ms: i64) -> Option<Duration> {
    let left = u64::try_from(retry_at_ms.saturating_sub(now)).ok()?;
    (left > 0 && left <= MAX_BACKOFF_SECS * 1_000).then(|| Duration::from_millis(left))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{future::Future, task::Poll};

    #[test]
    fn a_retry_deadline_beyond_any_backoff_has_passed() {
        assert_eq!(retry_wait(1_000, 0), None);
        assert_eq!(retry_wait(1_000, 1_000), None);
        assert_eq!(retry_wait(1_000, 1_001), Some(Duration::from_millis(1)));
        assert_eq!(retry_wait(1_000, 301_000), Some(backoff(100)));
        assert_eq!(retry_wait(1_000, 301_001), None);
        assert_eq!(retry_wait(i64::MIN, i64::MAX), None);
    }

    #[test]
    fn advertisement_skip_log_levels() {
        for reason in ["catalog_missing_capability", "missing_from_supervisor"] {
            assert_eq!(
                DiscoveryIssue::new(reason).advertisement_log_level(),
                tracing::Level::DEBUG,
                "{reason}"
            );
        }
        for reason in [
            "catalog_not_ready",
            "missing_from_catalog",
            "unknown_reason",
        ] {
            assert_eq!(
                DiscoveryIssue::new(reason).advertisement_log_level(),
                tracing::Level::WARN,
                "{reason}"
            );
        }
    }

    #[test]
    fn participants_are_read_again_only_on_change_failure_or_age() {
        let start = tokio::time::Instant::now();
        let mut advertisement = NodeAdvertisement::default();
        assert!(advertisement.discovery_due(start), "nothing was read yet");

        advertisement.initialized = true;
        advertisement.schedule_discovery(start, true);
        assert!(!advertisement.discovery_due(start + Duration::from_secs(9 * 60)));
        assert!(advertisement.discovery_due(start + DISCOVERY_HEARTBEAT));
        advertisement.request_discovery();
        assert!(advertisement.discovery_due(start), "a change can't wait");
        advertisement.schedule_discovery(start, false);
        assert!(advertisement.discovery_due(start + DISCOVERY_WITHOUT_NOTICES));

        // A module that can't be used by moves is a settled answer, but one
        // that is starting is asked again, ever more rarely.
        advertisement.skips.insert(
            "settled".into(),
            DiscoveryIssue::new("catalog_missing_capability"),
        );
        advertisement.schedule_discovery(start, true);
        assert!(!advertisement.discovery_due(start + Duration::from_secs(300)));
        advertisement
            .skips
            .insert("warming".into(), DiscoveryIssue::new("catalog_not_ready"));
        advertisement.schedule_discovery(start, true);
        assert!(advertisement.discovery_due(start + Duration::from_secs(8)));
        for _ in 0..9 {
            advertisement.schedule_discovery(start, true);
        }
        assert!(!advertisement.discovery_due(start + Duration::from_secs(299)));
        assert!(advertisement.discovery_due(start + Duration::from_secs(300)));
    }

    /// The last announced generation stays readable after the watch is lost, so
    /// it alone doesn't show that changes are still announced.
    #[test]
    fn announcements_count_only_while_the_catalog_watch_is_live() {
        use crate::sessions::{ProviderCacheHealth, ProviderResolution};
        use std::sync::atomic::AtomicBool;

        struct Providers(AtomicBool);
        #[async_trait::async_trait]
        impl ProviderResolver for Providers {
            async fn resolve_provider(&self, _: &str) -> ProviderResolution {
                ProviderResolution::Unprovided
            }

            fn cache_health(&self) -> ProviderCacheHealth {
                ProviderCacheHealth {
                    watch_live: self.0.load(Ordering::Relaxed),
                    ..Default::default()
                }
            }
        }

        let source = Arc::new(Providers(AtomicBool::new(true)));
        let shared: Arc<dyn ProviderResolver> = source.clone();
        let providers = Arc::downgrade(&shared);
        let (generation, changes) = tokio::sync::watch::channel(None);
        let catalog = Some(changes);
        assert!(
            !catalog_announced(&catalog, &providers),
            "nothing announced"
        );
        generation.send_replace(Some(1));
        assert!(catalog_announced(&catalog, &providers));
        assert!(!catalog_announced(&None, &providers));

        source.0.store(false, Ordering::Relaxed);
        assert!(!catalog_announced(&catalog, &providers), "watch lost");
        let start = tokio::time::Instant::now();
        let mut advertisement = NodeAdvertisement {
            initialized: true,
            ..Default::default()
        };
        advertisement.schedule_discovery(start, catalog_announced(&catalog, &providers));
        assert!(advertisement.discovery_due(start + DISCOVERY_WITHOUT_NOTICES));

        source.0.store(true, Ordering::Relaxed);
        assert!(catalog_announced(&catalog, &providers), "watch regained");
        advertisement.schedule_discovery(start, catalog_announced(&catalog, &providers));
        assert!(!advertisement.discovery_due(start + DISCOVERY_WITHOUT_NOTICES));
    }

    #[tokio::test]
    async fn sql_wait_returns_after_blocking_captures_drop() {
        #[derive(Debug, PartialEq)]
        enum Event {
            CaptureDropped { sql_active: bool },
            WaitReturned,
        }

        struct Capture {
            sql: Arc<SqlOperations>,
            events: Arc<Mutex<Vec<Event>>>,
        }

        impl Drop for Capture {
            fn drop(&mut self) {
                self.events.lock().unwrap().push(Event::CaptureDropped {
                    sql_active: self.sql.count.load(Ordering::Acquire) == 1,
                });
            }
        }

        let sql = Arc::new(SqlOperations::default());
        let events = Arc::new(Mutex::new(Vec::new()));
        let capture = Capture {
            sql: sql.clone(),
            events: events.clone(),
        };
        let job = tokio::task::spawn_blocking(sql.tracked(move || {
            std::hint::black_box(&capture);
        }));

        sql.wait().await;
        events.lock().unwrap().push(Event::WaitReturned);
        job.await.unwrap();
        // Recording the count at Drop also detects early idle if the blocking
        // thread finishes before the waiter is scheduled.
        assert_eq!(
            *events.lock().unwrap(),
            [
                Event::CaptureDropped { sql_active: true },
                Event::WaitReturned,
            ]
        );
    }

    #[tokio::test]
    async fn retry_diagnostics_count_toward_health_only_while_the_move_is_open() {
        let (dir, descriptor) = crate::tests::scratch_descriptor("move-driver-diagnostics");
        let store = RegistryStore::open(&descriptor).unwrap();
        let mut row = AgentMove {
            cut_id: "diag".into(),
            agent_id: "agent-diag".into(),
            side: entorhinal_core::move_store::MoveSide::Source,
            peer: "peer".into(),
            step: entorhinal_core::move_store::MoveStep::Sealed,
            plan: serde_json::json!({"_source": {"errors": [{"code": "hub_not_ready", "op": "hub.move"}]}}),
            request_body: None,
            record_version: 1,
            claim_version: None,
            claim_take_body: None,
            claim_take_version: None,
            claim_landed_version: None,
            seal_sent: false,
            abort_requested: None,
            hold: None,
            cut_accept: None,
            reason: None,
            detail: None,
            request_key: None,
            attempts: 0,
            activated_at_ms: None,
            created_at_ms: 0,
            updated_at_ms: 0,
            kind: None,
            archive_id: None,
            protection_ticket: None,
        };
        store.insert_agent_move(&row).unwrap();
        let slot = Arc::new(Mutex::new(Some(store)));
        let handler = ProjectsHandler::with_runtime("diag-test".into(), || 0);
        let worker = Worker {
            store: Arc::downgrade(&slot),
            sql_operations: Arc::default(),
            door: handler.door_client.clone(),
            discovery: handler.participant_discovery.clone(),
            health: handler.health.clone(),
            clock: handler.clock,
            wake: handler.move_wake.clone(),
        };
        worker.gauges().await.unwrap();
        assert_eq!(worker.health.move_errors.load(Ordering::Relaxed), 1);

        // The same diagnostics on an aborted move stay readable but no longer
        // keep the module degraded.
        row.step = entorhinal_core::move_store::MoveStep::Aborted;
        worker.save(&mut row, false).await.unwrap();
        assert_eq!(
            worker.row("diag").await.unwrap().plan["_source"]["errors"][0]["code"],
            "hub_not_ready"
        );
        assert_eq!(worker.health.move_errors.load(Ordering::Relaxed), 0);
        drop(slot);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn panicked_cut_releases_owner_records_hold_and_redrives_after_backoff() {
        let (dir, descriptor) = crate::tests::scratch_descriptor("move-driver-panic");
        let store = RegistryStore::open(&descriptor).unwrap();
        let row = |cut: &str| AgentMove {
            cut_id: cut.into(),
            agent_id: format!("agent-{cut}"),
            side: entorhinal_core::move_store::MoveSide::Receiver,
            peer: "peer".into(),
            step: entorhinal_core::move_store::MoveStep::PickedUp,
            plan: serde_json::json!({}),
            request_body: None,
            record_version: 1,
            claim_version: None,
            claim_take_body: None,
            claim_take_version: None,
            claim_landed_version: None,
            seal_sent: false,
            abort_requested: None,
            hold: None,
            cut_accept: None,
            reason: None,
            detail: None,
            request_key: None,
            attempts: 0,
            activated_at_ms: None,
            created_at_ms: 0,
            updated_at_ms: 0,
            kind: None,
            archive_id: None,
            protection_ticket: None,
        };
        store.insert_agent_move(&row("bad")).unwrap();
        store.insert_agent_move(&row("other")).unwrap();
        let slot = Arc::new(Mutex::new(Some(store)));
        let handler = ProjectsHandler::with_runtime("panic-test".into(), || 0);
        let worker = Worker {
            store: Arc::downgrade(&slot),
            sql_operations: Arc::default(),
            door: handler.door_client.clone(),
            discovery: handler.participant_discovery.clone(),
            health: handler.health.clone(),
            clock: handler.clock,
            wake: handler.move_wake.clone(),
        };
        let bad = ("bad".to_owned(), false);
        let other = ("other".to_owned(), false);
        let mut owners = TaskOwners::default();
        let mut tasks = tokio::task::JoinSet::new();
        assert!(owners.acquire(bad.clone()));
        owners.track(
            tasks.spawn(async {
                panic!("scripted move task panic");
                #[allow(unreachable_code)]
                ("bad".into(), false)
            }),
            bad.clone(),
        );
        let (release, gate) = tokio::sync::oneshot::channel();
        assert!(owners.acquire(other.clone()));
        owners.track(
            tasks.spawn(async {
                gate.await.unwrap();
                ("other".into(), false)
            }),
            other.clone(),
        );
        owners
            .joined(&worker, tasks.join_next_with_id().await.unwrap())
            .await;
        let held = worker.row("bad").await.unwrap();
        assert_eq!(held.hold.unwrap()["code"], "move_task_failed");
        assert_eq!(worker.health.move_task_panics.load(Ordering::Relaxed), 1);
        assert_eq!(worker.health.move_errors.load(Ordering::Relaxed), 1);
        assert!(
            !owners.acquire(bad.clone()),
            "panic retries must honor the deadline"
        );
        assert!(
            !owners.acquire(other.clone()),
            "the other cut still owns its task"
        );
        release.send(()).unwrap();
        owners
            .joined(&worker, tasks.join_next_with_id().await.unwrap())
            .await;
        assert!(worker.row("other").await.unwrap().hold.is_none());
        assert!(
            owners.acquire(other),
            "a healthy completion releases its slot"
        );
        tokio::time::advance(backoff(held.attempts)).await;
        assert!(
            owners.acquire(bad.clone()),
            "panicked cut must be eligible for re-drive"
        );
        let redrive = worker.clone();
        owners.track(
            tasks.spawn(async move {
                let mut row = redrive.row("bad").await.unwrap();
                row.step = entorhinal_core::move_store::MoveStep::Done;
                row.hold = None;
                redrive.save(&mut row, false).await.unwrap();
                ("bad".into(), false)
            }),
            bad,
        );
        owners
            .joined(&worker, tasks.join_next_with_id().await.unwrap())
            .await;
        assert_eq!(
            worker.row("bad").await.unwrap().step,
            entorhinal_core::move_store::MoveStep::Done
        );
        assert_eq!(worker.health.move_errors.load(Ordering::Relaxed), 0);
        drop(slot);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn driver_retries_a_panicked_move_without_another_signal() {
        let (dir, descriptor) = crate::tests::scratch_descriptor("move-driver-panic-retry");
        let store = RegistryStore::open(&descriptor).unwrap();
        store
            .insert_agent_move(&AgentMove {
                cut_id: "panics".into(),
                agent_id: "agent-panics".into(),
                side: MoveSide::Receiver,
                peer: "peer".into(),
                step: MoveStep::PickedUp,
                plan: serde_json::json!({}),
                request_body: None,
                record_version: 1,
                claim_version: None,
                claim_take_body: None,
                claim_take_version: None,
                claim_landed_version: None,
                seal_sent: false,
                abort_requested: None,
                hold: None,
                cut_accept: None,
                reason: None,
                detail: None,
                request_key: None,
                attempts: 0,
                activated_at_ms: None,
                created_at_ms: 0,
                updated_at_ms: 0,
                kind: None,
                archive_id: None,
                protection_ticket: None,
            })
            .unwrap();
        let handler = ProjectsHandler::with_runtime("panic-retry".into(), || 0);
        *handler.store.lock().unwrap() = Some(store);
        let wake = handler.move_wake.clone();
        wake.panic_first_task.store(true, Ordering::Relaxed);
        let mut started = wake.started.subscribe();
        handler.start_move_driver();
        // The only signal of this test: it starts the task that panics.
        wake.notify_one();

        let retried = tokio::time::timeout(
            Duration::from_secs(60),
            started.wait_for(|started| *started >= 2),
        )
        .await
        .is_ok();
        assert_eq!(handler.health.move_task_panics.load(Ordering::Relaxed), 1);
        handler.stop_move_driver().await;
        *handler.store.lock().unwrap() = None;
        std::fs::remove_dir_all(dir).unwrap();
        assert!(retried, "the panicked move never ran again");
    }

    #[tokio::test]
    async fn agent_rest_parks_an_existing_move_and_restarts_it_without_losing_the_checkpoint() {
        use entorhinal_core::computer_removal::{RemovalObservation, RemovedBy};
        let (dir, descriptor) = crate::tests::scratch_descriptor("agent-rest-open-move");
        let store = RegistryStore::open(&descriptor).unwrap();
        let row = AgentMove {
            cut_id: "cut-retained".into(),
            agent_id: "agent_0000000000000051".into(),
            side: MoveSide::Source,
            peer: "other-computer".into(),
            step: MoveStep::Published,
            plan: serde_json::json!({"_source":{"published_at_ms":55}}),
            request_body: None,
            record_version: 1,
            claim_version: None,
            claim_take_body: None,
            claim_take_version: None,
            claim_landed_version: None,
            seal_sent: false,
            abort_requested: None,
            hold: None,
            cut_accept: None,
            reason: None,
            detail: None,
            request_key: None,
            attempts: 0,
            activated_at_ms: None,
            created_at_ms: 50,
            updated_at_ms: 55,
            kind: None,
            archive_id: None,
            protection_ticket: None,
        };
        store.insert_agent_move(&row).unwrap();
        let handler = ProjectsHandler::with_runtime("agent-rest-open-move".into(), || 700);
        *handler.store.lock().unwrap() = Some(store.clone());
        let mut started = handler.move_wake.started.subscribe();
        handler.start_move_driver();
        handler.move_wake.notify_one();
        tokio::time::timeout(
            Duration::from_secs(5),
            started.wait_for(|count| *count != 0),
        )
        .await
        .unwrap()
        .unwrap();
        handler
            .apply_removal_observation(
                RemovalObservation::Removed {
                    at_ms: 60,
                    by: RemovedBy::OtherDevice,
                    box_id: None,
                },
                true,
            )
            .await
            .unwrap();
        let checkpoint = store.agent_move(&row.cut_id).unwrap().unwrap();
        assert_eq!(checkpoint.plan, row.plan);
        assert_eq!(checkpoint.step, MoveStep::Published);
        let parked_at = *started.borrow();
        handler.start_move_driver();
        assert!(handler.move_driver_task.lock().unwrap().is_none());
        handler
            .apply_removal_observation(RemovalObservation::InAccount, true)
            .await
            .unwrap();
        tokio::time::timeout(
            Duration::from_secs(5),
            started.wait_for(|count| *count > parked_at),
        )
        .await
        .unwrap()
        .unwrap();
        handler.stop_move_driver().await;
        assert_eq!(
            store.agent_move(&row.cut_id).unwrap().unwrap().plan,
            row.plan
        );
        drop(handler);
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn notify_one_wakes_move_driver_with_head_handover_waiting() {
        let (dir, descriptor) = crate::tests::scratch_descriptor("move-wake-head-handover");
        let store = RegistryStore::open(&descriptor).unwrap();
        let handler = Arc::new(ProjectsHandler::with_runtime(
            "move-wake-head-handover".into(),
            || 0,
        ));
        let _ = handler.this.set(Arc::downgrade(&handler));
        *handler.store.lock().unwrap() = Some(store);
        handler.health.store_ready.store(true, Ordering::Release);

        // Start head_handover before the move driver, matching startup order.
        handler.start_head_handover();
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        handler.start_move_driver();
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }

        handler
            .store
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .insert_agent_move(&AgentMove {
                cut_id: "cut-handover-wake".into(),
                agent_id: "agent-handover-wake".into(),
                side: MoveSide::Source,
                peer: "peer".into(),
                step: MoveStep::Preparing,
                plan: serde_json::json!({}),
                request_body: None,
                record_version: 0,
                claim_version: None,
                claim_take_body: None,
                claim_take_version: None,
                claim_landed_version: None,
                seal_sent: false,
                abort_requested: None,
                hold: None,
                cut_accept: None,
                reason: None,
                detail: None,
                request_key: None,
                attempts: 0,
                activated_at_ms: None,
                created_at_ms: 0,
                updated_at_ms: 0,
                kind: None,
                archive_id: None,
                protection_ticket: None,
            })
            .unwrap();

        let mut started = handler.move_wake.started.subscribe();
        handler.move_wake.notify_one();

        let woke = tokio::time::timeout(
            Duration::from_secs(5),
            started.wait_for(|count| *count >= 1),
        )
        .await
        .is_ok();
        handler.stop_head_handover().await;
        handler.stop_move_driver().await;
        *handler.store.lock().unwrap() = None;
        std::fs::remove_dir_all(dir).unwrap();
        assert!(
            woke,
            "move driver missed notify_one while head_handover was waiting"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn notify_one_reaches_move_driver_alongside_another_subscriber() {
        let (dir, descriptor) = crate::tests::scratch_descriptor("move-wake-multi-sub");
        let store = RegistryStore::open(&descriptor).unwrap();
        let handler = ProjectsHandler::with_runtime("move-wake-multi-sub".into(), || 0);
        *handler.store.lock().unwrap() = Some(store);

        let mut peer_signals = handler.move_wake.subscribe();
        let peer_task = tokio::spawn(async move {
            peer_signals.notified().await;
        });
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        handler.start_move_driver();
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }

        handler
            .store
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .insert_agent_move(&AgentMove {
                cut_id: "cut-multi-sub".into(),
                agent_id: "agent-multi-sub".into(),
                side: MoveSide::Source,
                peer: "peer".into(),
                step: MoveStep::Preparing,
                plan: serde_json::json!({}),
                request_body: None,
                record_version: 0,
                claim_version: None,
                claim_take_body: None,
                claim_take_version: None,
                claim_landed_version: None,
                seal_sent: false,
                abort_requested: None,
                hold: None,
                cut_accept: None,
                reason: None,
                detail: None,
                request_key: None,
                attempts: 0,
                activated_at_ms: None,
                created_at_ms: 0,
                updated_at_ms: 0,
                kind: None,
                archive_id: None,
                protection_ticket: None,
            })
            .unwrap();

        let mut started = handler.move_wake.started.subscribe();
        handler.move_wake.notify_one();

        let driver_woke = tokio::time::timeout(
            Duration::from_secs(5),
            started.wait_for(|count| *count >= 1),
        )
        .await
        .is_ok();
        let peer_woke = tokio::time::timeout(Duration::from_secs(5), peer_task)
            .await
            .is_ok();
        handler.stop_move_driver().await;
        *handler.store.lock().unwrap() = None;
        std::fs::remove_dir_all(dir).unwrap();
        assert!(
            driver_woke,
            "move driver missed notify_one while another MoveSignals subscriber was waiting"
        );
        assert!(peer_woke, "second MoveSignals subscriber missed notify_one");
    }

    #[tokio::test(start_paused = true)]
    async fn notify_during_active_poll_wakes_the_next_wait() {
        let wake = Arc::new(MoveWake::default());
        let mut signals = wake.subscribe();
        signals.handled();
        wake.notify_one();
        assert!(
            tokio::time::timeout(Duration::from_secs(1), signals.notified())
                .await
                .is_ok(),
            "wake arriving between handled() and notified() was lost"
        );
    }

    #[tokio::test]
    async fn startup_reopens_after_stopping_kind_default_reconciliation() {
        let (dir, descriptor) = crate::tests::scratch_descriptor("default-sql-restart");
        let handler = ProjectsHandler::with_runtime("default-sql-restart".into(), || 0);
        *handler.store.lock().unwrap() = Some(RegistryStore::open(&descriptor).unwrap());
        let (entered, running) = tokio::sync::oneshot::channel();
        let (release, gate) = std::sync::mpsc::channel::<()>();
        let gate = Mutex::new(Some((entered, gate)));
        let mut defaults = handler.kind_default_work();
        defaults.before_automatic_sql = Some(Arc::new(move || {
            let (entered, gate) = gate.lock().unwrap().take().unwrap();
            entered.send(()).unwrap();
            let _ = gate.recv();
        }));

        handler.start_move_driver();
        let move_sql = handler
            .move_driver_task
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .sql
            .clone();
        // Hold the move SQL tracker open to pause shutdown after the hub drains
        // and before catalog shutdown. The queued job doesn't own a store handle.
        let queued_move = move_sql.tracked(|| ());
        let mut restart = std::pin::pin!(async {
            crate::tests::stop_store_tasks(&handler).await;
            drop(handler.store.lock().unwrap().take());
            RegistryStore::open(&descriptor)
        });
        tokio::select! {
            _ = &mut restart => panic!("shutdown skipped the move SQL drain"),
            _ = move_sql.waiting.notified() => {},
        }

        // Run only the catalog's automatic reconciliation, so unrelated poll
        // jobs cannot mask a drain that missed the kind-default SQL job.
        *handler.catalog_poll_task.lock().unwrap() = Some(tokio::spawn(async move {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
            let _ = defaults.reconcile(deadline).await;
        }));
        tokio::time::timeout(Duration::from_secs(30), running)
            .await
            .expect("kind-default SQL did not take the store")
            .unwrap();
        queued_move();

        let early_reopen = tokio::select! {
            biased;
            result = &mut restart => Some(result),
            _ = handler.catalog_sql.waiting.notified() => None,
        };
        let catalog_waits_for_default = handler.catalog_sql.count.load(Ordering::Acquire) == 1;
        release.send(()).unwrap();
        let reopened = match early_reopen {
            Some(result) => result,
            None => restart.await,
        };
        handler.hub_sql.wait().await;
        drop(reopened.expect("restart found the old kind-default job still holding the store"));
        assert!(
            catalog_waits_for_default,
            "catalog stop missed its kind-default job"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn stop_move_driver_waits_for_blocking_sql_before_store_reopen() {
        let (dir, descriptor) = crate::tests::scratch_descriptor("move-driver-stop");
        let handler = ProjectsHandler::with_runtime("sql-drain".into(), || 0);
        *handler.store.lock().unwrap() = Some(RegistryStore::open(&descriptor).unwrap());
        handler.start_move_driver();
        let sql = handler
            .move_driver_task
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .sql
            .clone();
        let worker = Worker {
            store: Arc::downgrade(&handler.store),
            sql_operations: sql.clone(),
            door: handler.door_client.clone(),
            discovery: handler.participant_discovery.clone(),
            health: handler.health.clone(),
            clock: handler.clock,
            wake: handler.move_wake.clone(),
        };
        let (entered, running) = tokio::sync::oneshot::channel();
        let (release, gate) = std::sync::mpsc::channel();
        let blocked_worker = worker.clone();
        let operation = tokio::spawn(async move {
            blocked_worker
                .sql(move |store| {
                    entered.send(()).unwrap();
                    gate.recv().unwrap();
                    store.list_open_agent_moves()
                })
                .await
        });
        running.await.unwrap();
        operation.abort();
        assert!(operation.await.unwrap_err().is_cancelled());

        let mut stop = Box::pin(handler.stop_move_driver());
        let stopped_early = tokio::select! {
            _ = &mut stop => true,
            _ = sql.waiting.notified() => {
                // Poll after the driver and its move tasks have drained, not merely after stop begins.
                std::future::poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx).is_ready())).await
            }
        };
        // Release the blocking thread even if shutdown returned early, so a red test cannot hang.
        release.send(()).unwrap();
        if stopped_early {
            sql.wait().await;
        } else {
            stop.await;
        }
        assert!(
            !stopped_early,
            "stop_move_driver returned while blocking SQL still held the writer lease"
        );

        assert_eq!(
            worker
                .sql::<()>(|_| panic!("SQL panic exercises the drop guard"))
                .await
                .unwrap_err()
                .code,
            "storage_error"
        );
        assert_eq!(sql.count.load(Ordering::Acquire), 0);

        *handler.store.lock().unwrap() = None;
        *handler.store.lock().unwrap() = Some(RegistryStore::open(&descriptor).unwrap());
        handler.start_move_driver();
        handler.stop_move_driver().await;
        handler.stop_move_driver().await;
        *handler.store.lock().unwrap() = None;
        std::fs::remove_dir_all(dir).unwrap();
    }
}
