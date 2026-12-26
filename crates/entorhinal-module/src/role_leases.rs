//! Local role lease watches. A notice gives the consumer an absolute deadline
//! in the computer's monotonic clock domain; reception never extends it.

use std::{
    collections::{BTreeSet, HashMap},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_protocol::Principal;
use tokio::{
    sync::{mpsc, oneshot, watch, Notify},
    time::Instant,
};

use crate::{
    encode_result, participant_discovery::ParticipantDiscovery, watches::WatchTransport,
    HandlerError, ProjectsHandler, RouteKey,
};

pub(crate) mod declarations;
#[cfg(test)]
pub(crate) mod tests;

pub(super) const WATCH: &str = "role.lease";
pub(super) const ACK: &str = "role.lease.ack";
pub(super) const RELEASE: &str = "role.lease.release";
pub(super) const YIELD: &str = "role.lease.yield";
pub(super) const RENEW: &str = "role.renew";
const ACQUIRE: &str = "role.acquire";
const TRANSFER: &str = "role.handback";
const ACK_MS: u64 = 5_000;
pub(super) const LEASE_MS: u64 = 60_000;
const RENEW_MS: u64 = 20_000;
/// How long writes that can't reach the hub are retried every `RETRY_MS`. A
/// renewal first falls due `RENEW_MS` into the acting window, so this is the
/// time left in which a retry can still extend that window without a gap.
/// After it, rapid retries gain nothing: writes drop to one per `PROBE_MS` and
/// hand-back requests wait until the hub answers.
const LINK_MS: u64 = 25_000;
const ACT_MS: u64 = 45_000;
const RETRY_MS: u64 = 1_000;
/// The wait between writes once the hub has been unreachable for `LINK_MS`.
/// These writes must never stop: when no other computer writes the role,
/// nothing else would show this one that the hub is back.
const PROBE_MS: u64 = 5_000;
/// How long the watch may take to deliver a landed role write before the wait
/// is logged. It normally arrives within milliseconds.
const WATCH_LAG_MS: u64 = 5_000;
pub(super) const MAX_ROLE_BYTES: usize = 128;
/// How long one `catalog.list` read for role declarations may take.
const DECLARATION_READ: Duration = Duration::from_secs(5);
/// How long opening a watch waits for a fresh read before it decides with the
/// declarations it already has.
const DECLARATION_OPEN_WAIT: Duration = Duration::from_secs(2);
/// How often declarations are read again when the daemon's catalog change
/// signal isn't available.
const DECLARATION_TTL: Duration = Duration::from_secs(10);
/// The wait before reading again after a failed read; it doubles after each
/// further failure.
const DECLARATION_RETRY: Duration = Duration::from_secs(5);

pub(super) fn valid_role(role: &str) -> bool {
    role.len() <= MAX_ROLE_BYTES
        && role.split('.').all(|part| {
            !part.is_empty()
                && part.bytes().all(|b| {
                    b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-')
                })
        })
}

// A suspended holder must not extend its acting window while other computers run.
#[cfg(target_os = "linux")]
const LEASE_CLOCK: rustix::time::ClockId = rustix::time::ClockId::Boottime;

#[cfg(all(unix, not(target_os = "linux")))]
const LEASE_CLOCK: rustix::time::ClockId = rustix::time::ClockId::Monotonic;

#[cfg(unix)]
pub(super) fn monotonic_ms() -> u64 {
    let now = rustix::time::clock_gettime(LEASE_CLOCK);
    (now.tv_sec as u64) * 1_000 + (now.tv_nsec as u64) / 1_000_000
}

#[cfg(windows)]
#[allow(unsafe_code)]
pub(super) fn monotonic_ms() -> u64 {
    // SAFETY: GetTickCount64 has no arguments or pointer accesses and reads
    // the system uptime counter shared by all processes.
    unsafe { windows_sys::Win32::System::SystemInformation::GetTickCount64() }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct View {
    pub gen: i64,
    pub until_ms: Option<u64>,
    pub handback: bool,
}

#[derive(Serialize)]
#[cfg_attr(test, derive(Deserialize))]
struct Notice {
    holding: bool,
    gen: i64,
    valid_for_ms: u64,
    issued_at_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    handback: Option<bool>,
    seq: u64,
}

struct Client {
    route: RouteKey,
    /// The module that opened the watch, as the daemon authenticated it.
    module: Option<String>,
    /// Woken when the module's role declaration stops covering the role.
    withdrawn: Notify,
    watch_open: Arc<AtomicBool>,
    awaiting: Mutex<Option<(u64, u64)>>,
    acked: Notify,
    changed: Notify,
    view: Mutex<View>,
    control: mpsc::Sender<Control>,
}

pub(super) struct Leases {
    clients: Arc<Mutex<HashMap<String, Arc<Client>>>>,
    seq: AtomicU64,
    held: AtomicU64,
    clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    backend: watch::Sender<Option<Arc<dyn Backend>>>,
    declarations: Mutex<declarations::Declarations>,
    /// Where declarations are read from; `None` until the reader starts.
    declaration_source: Mutex<Option<Arc<dyn ParticipantDiscovery>>>,
    /// One `catalog.list` read at a time.
    declaration_reads: tokio::sync::Mutex<()>,
    /// Lines already logged by `info_once` and `warn_once`.
    logged: Mutex<BTreeSet<String>>,
    #[cfg(test)]
    log_lines: Mutex<Vec<String>>,
    #[cfg(test)]
    sample_views: HashMap<String, watch::Receiver<View>>,
    #[cfg(test)]
    pub(super) local_pass_complete: Notify,
    #[cfg(test)]
    before_local_refresh: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl Default for Leases {
    fn default() -> Self {
        Self {
            clients: Arc::default(),
            seq: AtomicU64::default(),
            held: AtomicU64::default(),
            clock: Arc::new(monotonic_ms),
            backend: watch::channel(None).0,
            declarations: Mutex::default(),
            declaration_source: Mutex::default(),
            declaration_reads: tokio::sync::Mutex::new(()),
            logged: Mutex::default(),
            #[cfg(test)]
            log_lines: Mutex::default(),
            #[cfg(test)]
            sample_views: HashMap::new(),
            #[cfg(test)]
            local_pass_complete: Notify::new(),
            #[cfg(test)]
            before_local_refresh: None,
        }
    }
}

struct Registration<'a> {
    leases: &'a Leases,
    role: String,
    holding: bool,
    watch_open: Arc<AtomicBool>,
    route: RouteKey,
    opened: Instant,
    last_seq: Option<u64>,
    end: Arc<Mutex<WatchEnd>>,
}

#[derive(Default)]
pub(super) enum WatchEnd {
    #[default]
    Other,
    CallerClosed,
    ModuleDraining,
    AckTimeout(u64),
    SendFailed(String),
    ViewsClosed,
    /// The module's role declaration no longer covers the role.
    DeclarationWithdrawn,
}

impl Registration<'_> {
    fn holding(&mut self, holding: bool) {
        if holding && !self.holding {
            self.leases.held.fetch_add(1, Ordering::Relaxed);
        } else if !holding && self.holding {
            self.leases.held.fetch_sub(1, Ordering::Relaxed);
        }
        self.holding = holding;
    }
}

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        let end = self.end.lock().unwrap();
        let (reason, unacked_seq, error) = match &*end {
            WatchEnd::Other => ("other", None, ""),
            WatchEnd::CallerClosed => ("caller_closed", None, ""),
            WatchEnd::ModuleDraining => ("module_draining", None, ""),
            WatchEnd::AckTimeout(seq) => ("ack_timeout", Some(*seq), ""),
            WatchEnd::SendFailed(error) => ("send_failed", None, error.as_str()),
            WatchEnd::ViewsClosed => ("views_closed", None, ""),
            WatchEnd::DeclarationWithdrawn => ("declaration_withdrawn", None, ""),
        };
        let line = format!("watch_end role={:?} channel={} epoch={} open_ms={} last_seq={:?} holding={} reason={} unacked_seq={:?} error={:?}",
            self.role, self.route.0, self.route.1, self.opened.elapsed().as_millis(), self.last_seq, self.holding, reason, unacked_seq, error);
        self.leases.info(&line);
        drop(end);
        self.watch_open.store(false, Ordering::Release);
        self.holding(false);
        self.leases.clients.lock().unwrap().remove(&self.role);
        if let Some(backend) = self.leases.backend.borrow().clone() {
            let clients = self.leases.clients.clone();
            let role = self.role.clone();
            tokio::spawn(async move {
                let deadline = Instant::now() + Duration::from_secs(5);
                if let Ok(Some(revision)) = backend
                    .read_handback_revision(&role, backend.local_box(), deadline)
                    .await
                {
                    // A reopened watch owns its request. A revision-checked
                    // delete protects a new request that lands after this check.
                    if !clients.lock().unwrap().contains_key(&role) {
                        let _ = backend
                            .delete_handback(&role, backend.local_box(), revision, deadline)
                            .await;
                    }
                }
            });
        }
    }
}

impl Leases {
    fn info(&self, line: &str) {
        #[cfg(test)]
        self.log_lines.lock().unwrap().push(line.to_owned());
        tracing::info!(target: "role_lease", "{line}");
    }

    fn warn(&self, line: &str) {
        #[cfg(test)]
        self.log_lines.lock().unwrap().push(line.to_owned());
        tracing::warn!(target: "role_lease", "{line}");
    }

    fn info_once(&self, line: String) {
        if self.logged.lock().unwrap().insert(line.clone()) {
            self.info(&line);
        }
    }

    fn warn_once(&self, line: String) {
        if self.logged.lock().unwrap().insert(line.clone()) {
            self.warn(&line);
        }
    }

    /// Whether `module` may lease `role`, by the role declarations from the
    /// last good catalog read. Never waits for a read.
    fn admit(&self, module: &str, role: &str) -> Result<(), HandlerError> {
        let admission = self.declarations.lock().unwrap().admit(module, role);
        match admission {
            declarations::Admission::Declared | declarations::Admission::BuiltIn => Ok(()),
            declarations::Admission::Forbidden => Err(HandlerError::new(
                "caller_forbidden",
                "only the module assigned to this role may open or control its lease",
            )),
            declarations::Admission::Conflict(modules) => {
                self.warn_once(format!(
                    "role_declaration_conflict role={role:?} modules={modules:?}"
                ));
                let mut error = HandlerError::new(
                    "caller_forbidden",
                    "more than one module claims this role, so a declaration can't lease it",
                );
                error.detail = Some(json!({
                    "reason": "role_declaration_conflict",
                    "role": role,
                    "modules": modules,
                }));
                Err(error)
            }
        }
    }

    /// Installs one catalog read, then ends every open watch whose module the
    /// new declarations no longer admit for its role. The watch ends like any
    /// other closed watch, so its lease lapses and another computer's
    /// candidate can take the role.
    pub(super) fn apply_catalog(&self, catalog: &subc_client_rs::CatalogList) {
        let notes = self.declarations.lock().unwrap().apply(catalog);
        for note in notes {
            match note {
                declarations::Note::Info(line) => self.info_once(line),
                declarations::Note::Warn(line) => self.warn_once(line),
            }
        }
        // Read the clients only after the new declarations are in place. A
        // watch registered after this snapshot checks them itself.
        let open: Vec<(String, Arc<Client>)> = self
            .clients
            .lock()
            .unwrap()
            .iter()
            .map(|(role, client)| (role.clone(), client.clone()))
            .collect();
        for (role, client) in open {
            let Some(module) = &client.module else {
                continue;
            };
            if self.admit(module, &role).is_err() {
                self.warn(&format!(
                    "declaration_withdrawn role={role:?} module={module:?} channel={} epoch={}",
                    client.route.0, client.route.1
                ));
                client.withdrawn.notify_one();
            }
        }
    }

    /// Reads `catalog.list` once and installs it. False when no reader is
    /// attached or the read failed; the last good declarations stay in use.
    pub(super) async fn refresh_declarations(&self) -> bool {
        let Some(source) = self.declaration_source.lock().unwrap().clone() else {
            return false;
        };
        let _one_read = self.declaration_reads.lock().await;
        match tokio::time::timeout(DECLARATION_READ, source.installed_catalog()).await {
            Ok(Ok(catalog)) => {
                self.apply_catalog(&catalog);
                true
            }
            Ok(Err(error)) => {
                tracing::debug!(target: "role_lease", ?error, "role declaration read failed");
                false
            }
            Err(_) => {
                tracing::debug!(target: "role_lease", "role declaration read timed out");
                false
            }
        }
    }

    fn reads_declarations(&self) -> bool {
        self.declaration_source.lock().unwrap().is_some()
    }

    /// Starts keeping declarations current: one read now, another after each
    /// daemon catalog change, or every `DECLARATION_TTL` without that signal.
    /// A second call does nothing.
    pub(super) fn read_declarations(
        self: &Arc<Self>,
        source: Arc<dyn ParticipantDiscovery>,
        mut changes: Option<watch::Receiver<Option<u64>>>,
    ) {
        {
            let mut slot = self.declaration_source.lock().unwrap();
            if slot.is_some() {
                return;
            }
            *slot = Some(source);
        }
        let leases = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut failures: u32 = 0;
            loop {
                let Some(strong) = leases.upgrade() else {
                    return;
                };
                let read = strong.refresh_declarations().await;
                drop(strong);
                failures = if read { 0 } else { (failures + 1).min(4) };
                let delay = match (read, changes.is_some()) {
                    // Double the wait after each failure in a row, up to 40 s,
                    // so a daemon outage isn't polled hard.
                    (false, _) => Some(DECLARATION_RETRY * (1 << (failures - 1))),
                    (true, false) => Some(DECLARATION_TTL),
                    (true, true) => None,
                };
                tokio::select! {
                    changed = async {
                        match changes.as_mut() {
                            Some(changes) => changes.changed().await.is_ok(),
                            None => std::future::pending().await,
                        }
                    } => {
                        if !changed {
                            // The signal is gone: fall back to the timer.
                            changes = None;
                        }
                    }
                    () = async {
                        match delay {
                            Some(delay) => tokio::time::sleep(delay).await,
                            None => std::future::pending().await,
                        }
                    } => {}
                }
            }
        });
    }

    pub(super) fn held(&self) -> u64 {
        self.held.load(Ordering::Relaxed)
    }

    pub(super) fn now(&self) -> u64 {
        (self.clock)()
    }

    #[cfg(test)]
    pub(super) fn sample_clock(&mut self, clock: impl Fn() -> u64 + Send + Sync + 'static) {
        self.clock = Arc::new(clock);
    }

    #[cfg(test)]
    pub(super) fn sample_sequence(&self, last_emitted: u64) {
        self.seq.store(last_emitted, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(super) fn sample_view(&mut self, role: &str, view: watch::Receiver<View>) {
        self.sample_views.insert(role.into(), view);
    }

    #[cfg(test)]
    pub(crate) fn baseline_lease(&self, role: &str, gen: i64) -> impl Drop + '_ {
        let (client, mut registration) = self
            .register(
                role.into(),
                (73, 4),
                None,
                mpsc::channel(1).0,
                Arc::default(),
            )
            .unwrap();
        *client.view.lock().unwrap() = View {
            gen,
            // A full lease, so a slow test machine can't let it lapse on the
            // real clock between taking it and the read that checks it.
            until_ms: Some(self.now() + LEASE_MS),
            handback: false,
        };
        registration.holding(true);
        registration
    }

    #[cfg(test)]
    pub(super) fn declarations_loaded(&self) -> bool {
        self.declarations.lock().unwrap().loaded()
    }

    #[cfg(test)]
    pub(super) fn sample_before_local_refresh(&mut self, hook: impl Fn() + Send + Sync + 'static) {
        self.before_local_refresh = Some(Arc::new(hook));
    }

    fn register(
        &self,
        role: String,
        route: RouteKey,
        module: Option<String>,
        control: mpsc::Sender<Control>,
        end: Arc<Mutex<WatchEnd>>,
    ) -> Result<(Arc<Client>, Registration<'_>), HandlerError> {
        use std::collections::hash_map::Entry;

        let watch_open = Arc::new(AtomicBool::new(true));
        let client = Arc::new(Client {
            route,
            module,
            withdrawn: Notify::new(),
            watch_open: watch_open.clone(),
            awaiting: Mutex::default(),
            acked: Notify::new(),
            changed: Notify::new(),
            view: Mutex::default(),
            control,
        });
        match self.clients.lock().unwrap().entry(role.clone()) {
            Entry::Occupied(_) => {
                return Err(HandlerError::new(
                    "lease_watch_exists",
                    "a watch is already open for this role",
                ));
            }
            Entry::Vacant(entry) => entry.insert(client.clone()),
        };
        self.info(&format!(
            "watch_open role={role:?} channel={} epoch={}",
            route.0, route.1
        ));
        Ok((
            client,
            Registration {
                leases: self,
                role,
                holding: false,
                watch_open,
                route,
                opened: Instant::now(),
                last_seq: None,
                end,
            },
        ))
    }

    fn client(
        &self,
        role: &str,
        route: RouteKey,
        requested: &str,
    ) -> Result<Arc<Client>, HandlerError> {
        let clients = self.clients.lock().unwrap();
        match clients.get(role) {
            Some(client) if client.route == route => Ok(client.clone()),
            client => {
                let reason = match client {
                    Some(client) => format!(
                        "different_route registered_channel={} registered_epoch={}",
                        client.route.0, client.route.1
                    ),
                    None => "no_watch_registered".to_owned(),
                };
                self.warn(&format!(
                    "control_refused role={role:?} channel={} epoch={} {requested} reason={reason}",
                    route.0, route.1
                ));
                Err(if client.is_some() {
                    HandlerError::new(
                        "caller_forbidden",
                        "use the route that opened the role lease watch",
                    )
                } else {
                    HandlerError::new(
                        "lease_watch_closed",
                        "no role lease watch is open for this role; it may have ended after an unacknowledged notice. Open a new watch.",
                    )
                })
            }
        }
    }

    async fn notices(
        &self,
        transport: &impl WatchTransport,
        client: &Client,
        mut registration: Registration<'_>,
        mut views: watch::Receiver<View>,
    ) -> Result<(), HandlerError> {
        let mut requested = false;
        loop {
            let view = *views.borrow_and_update();
            let issued_at_ms = self.now();
            let valid_for_ms = view
                .until_ms
                .unwrap_or_default()
                .saturating_sub(issued_at_ms);
            let holding = valid_for_ms != 0;
            let seq = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
            registration.last_seq = Some(seq);
            *client.awaiting.lock().unwrap() = Some((seq, issued_at_ms + ACK_MS));
            *client.view.lock().unwrap() = view;
            let notice = Notice {
                holding,
                gen: view.gen,
                valid_for_ms,
                issued_at_ms,
                handback: (holding && (requested || view.handback)).then_some(view.handback),
                seq,
            };
            requested = holding && view.handback;
            let body = serde_json::to_vec(&notice).map_err(crate::invalid_params)?;
            registration.holding(holding);
            let expires = tokio::time::sleep(Duration::from_millis(valid_for_ms));
            tokio::pin!(expires);
            let ack = tokio::time::timeout(Duration::from_millis(ACK_MS), async {
                transport.emit(body).await?;
                client.acked.notified().await;
                Ok::<_, HandlerError>(())
            });
            tokio::pin!(ack);
            loop {
                tokio::select! {
                    result = &mut ack => {
                        match result {
                            Ok(Err(error)) => {
                                *registration.end.lock().unwrap() = WatchEnd::SendFailed(error.message.clone());
                                return Err(error);
                            }
                            Ok(Ok(())) => {},
                            Err(_) => {
                                *registration.end.lock().unwrap() = WatchEnd::AckTimeout(seq);
                                return Ok(());
                            },
                        }
                        break;
                    }
                    _ = &mut expires, if registration.holding => registration.holding(false),
                }
            }
            loop {
                tokio::select! {
                    result = views.changed() => {
                        if result.is_err() {
                            *registration.end.lock().unwrap() = WatchEnd::ViewsClosed;
                            return Ok(());
                        }
                        break;
                    }
                    _ = &mut expires, if registration.holding => registration.holding(false),
                }
            }
        }
    }

    pub(super) fn attach(&self, backend: Option<Arc<dyn Backend>>) {
        self.backend.send_replace(backend);
    }

    pub(super) fn changed(&self, role: &str) {
        if let Some(client) = self.clients.lock().unwrap().get(role) {
            client.changed.notify_one();
        }
    }

    pub(super) fn holding(&self, role: &str, gen: i64) -> bool {
        self.clients
            .lock()
            .unwrap()
            .get(role)
            .is_some_and(|client| {
                let view = client.view.lock().unwrap();
                view.gen == gen && view.until_ms.is_some_and(|until| self.now() < until)
            })
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Record {
    pub v: u64,
    pub holder: Option<String>,
    pub holder_ep: u64,
    pub gen: i64,
    pub writer: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub forced: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub seeded: bool,
    pub lease_ms: u64,
}

impl Record {
    pub(super) fn new(writer: &str, episode: u64, gen: i64, released: bool) -> Self {
        Self {
            v: 1,
            holder: (!released).then(|| writer.to_owned()),
            holder_ep: if released { 0 } else { episode },
            gen,
            writer: writer.into(),
            forced: false,
            seeded: false,
            lease_ms: LEASE_MS,
        }
    }
}

pub(super) fn accepts(
    body: &Record,
    previous: Option<&Record>,
    header: &crate::fleet_record::Header,
    writer_current: bool,
    historical: bool,
    seed: Option<(Option<String>, i64)>,
    is_current: impl Fn(&str, u64) -> bool,
) -> bool {
    use crate::hub_membership::box_id;
    if body.v != 1
        || body.lease_ms != LEASE_MS
        || body.gen <= 0
        || body.writer != header.writer
        || body.holder.as_ref().is_some_and(|holder| {
            !box_id(holder) && !holder.strip_prefix("engram:").is_some_and(box_id)
        })
        || (body.holder.is_none() && body.holder_ep != 0)
        || (body.forced && body.seeded)
    {
        return false;
    }
    if body.seeded {
        return (writer_current || historical)
            && previous.is_none()
            && body.holder_ep == 0
            && seed == Some((body.holder.clone(), body.gen));
    }
    if let Some(prior) = previous {
        if body.gen < prior.gen {
            return false;
        }
        if body.gen == prior.gen {
            return writer_current
                && !body.forced
                && prior.holder.as_deref() == Some(header.writer.as_str())
                && prior.holder_ep == header.writer_ep
                && (body.holder.is_none()
                    || (body.holder == prior.holder && body.holder_ep == prior.holder_ep));
        }
    }
    let consecutive = previous.filter(|prior| prior.gen.checked_add(1) == Some(body.gen));
    let replaced_removed = consecutive.is_some_and(|prior| {
        prior
            .holder
            .as_deref()
            .is_some_and(|holder| !is_current(holder, prior.holder_ep))
    });
    if body.forced {
        // A reader without a consecutive predecessor can accept a historical
        // holder. A closed episode can't replace a known predecessor.
        return (writer_current || (historical && consecutive.is_none()))
            && body.gen > 1
            && body.holder.as_deref() == Some(header.writer.as_str())
            && body.holder_ep == header.writer_ep
            && (consecutive.is_none() || replaced_removed);
    }
    // A first read or revision gap may expose a prior write from a computer
    // that has since been removed. It cannot replace a known predecessor.
    (writer_current || (historical && consecutive.is_none()))
        && body.holder.as_deref().is_some_and(|holder| {
            box_id(holder)
                && if holder == header.writer {
                    body.holder_ep == header.writer_ep
                } else {
                    consecutive.is_none_or(|prior| {
                        prior.holder.as_deref() == Some(header.writer.as_str())
                            && prior.holder_ep == header.writer_ep
                    })
                }
        })
}

pub(super) struct Observation {
    pub ready: bool,
    pub watch: (u64, u64),
    pub revision: u64,
    pub record: Option<Record>,
    pub local_episode: Option<u64>,
    pub holder_current: bool,
    pub holder_removed: bool,
}

impl Observation {
    fn own(&self, local: &str) -> bool {
        self.holder_current
            && self.record.as_ref().is_some_and(|record| {
                record.holder.as_deref() == Some(local)
                    && self.local_episode == Some(record.holder_ep)
            })
    }

    pub(super) fn gen(&self) -> i64 {
        self.record.as_ref().map_or(0, |record| record.gen)
    }
}

pub(super) struct Change {
    pub request_key: String,
    pub step: &'static str,
    pub expected: u64,
    pub writer_ep: u64,
    pub body: Record,
    pub vacancy_preference: Option<u64>,
}

pub(super) struct Confirmed {
    pub revision: u64,
    pub sent_ms: Option<u64>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Preference {
    pub v: u64,
    #[serde(rename = "box")]
    pub box_id: String,
    pub writer: String,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Handback {
    pub v: u64,
    #[serde(rename = "box")]
    pub box_id: String,
    pub gen: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Preferred {
    pub revision: u64,
    pub box_id: String,
    pub episode: u64,
}

#[derive(Clone)]
pub(super) struct CandidateRequest {
    pub revision: u64,
    pub gen: i64,
    pub episode: u64,
}

struct HandbackCleanup {
    box_id: String,
    revision: u64,
    read_only: bool,
}

#[async_trait::async_trait]
pub(super) trait Backend: Send + Sync {
    fn local_box(&self) -> &str;
    async fn role(&self, name: &str, deadline: Instant) -> Result<Observation, HandlerError>;
    async fn role_high_water(&self, _name: &str, _deadline: Instant) -> Result<i64, HandlerError> {
        Ok(0)
    }
    async fn preferred(
        &self,
        role: &str,
        deadline: Instant,
    ) -> Result<Option<Preferred>, HandlerError>;
    async fn handback(
        &self,
        role: &str,
        box_id: &str,
        deadline: Instant,
    ) -> Result<Option<CandidateRequest>, HandlerError>;
    fn link_events(&self) -> (&Notify, &Notify);
    async fn reread_offer(
        &self,
        role: &str,
        target: &Preferred,
        gen: i64,
        deadline: Instant,
    ) -> Result<bool, HandlerError>;
    async fn read_handback_revision(
        &self,
        role: &str,
        box_id: &str,
        deadline: Instant,
    ) -> Result<Option<u64>, HandlerError>;
    async fn put_handback(
        &self,
        role: &str,
        gen: i64,
        deadline: Instant,
    ) -> Result<(), HandlerError>;
    async fn delete_handback(
        &self,
        role: &str,
        box_id: &str,
        revision: u64,
        deadline: Instant,
    ) -> Result<(), HandlerError>;
    async fn write(
        &self,
        role: &str,
        change: &Change,
        deadline: Instant,
    ) -> Result<Confirmed, HandlerError>;
}

struct Control {
    gen: i64,
    yielding: bool,
    reply: oneshot::Sender<Result<bool, HandlerError>>,
}

/// What one lease watch has logged about its trouble keeping the lease, so a
/// loop that runs every second logs each change once.
#[derive(Default)]
struct Trouble {
    /// Error codes logged since a write last landed. An outage can alternate
    /// between codes, so each one is logged once rather than at every switch.
    write_codes: Vec<String>,
    /// The last landed revision logged as missing from the watch.
    waiting: u64,
    /// Something was logged that the next granted acting window resolves.
    open: bool,
}

impl Trouble {
    fn write_failed(&mut self, leases: &Leases, role: &str, step: &str, error: &HandlerError) {
        if self.write_codes.contains(&error.code) {
            return;
        }
        self.write_codes.push(error.code.clone());
        self.open = true;
        leases.warn(&format!(
            "role_write_failed role={role:?} step={step} code={} detail={}",
            error.code, error.message
        ));
    }

    fn write_landed(&mut self) {
        self.write_codes.clear();
    }

    fn waiting(&mut self, leases: &Leases, role: &str, current: u64, landed: u64) {
        self.waiting = landed;
        self.open = true;
        leases.warn(&format!(
            "role_waiting_watch role={role:?} current_revision={current} wait_revision={landed}"
        ));
    }

    fn lapsed(&mut self, leases: &Leases, role: &str, gen: i64, current: u64, landed: u64) {
        self.open = true;
        leases.warn(&format!(
            "lease_lapsed role={role:?} gen={gen} current_revision={current} wait_revision={landed}"
        ));
    }

    fn granted(&mut self, leases: &Leases, role: &str, gen: i64, revision: u64) {
        if std::mem::take(&mut self.open) {
            leases.info(&format!(
                "lease_resumed role={role:?} gen={gen} revision={revision}"
            ));
        }
    }
}

/// Whether writes have failed to reach the hub for `LINK_MS` by `now`.
fn link_lost(failed_since: Option<u64>, now: u64) -> bool {
    failed_since.is_some_and(|first| now.saturating_sub(first) >= LINK_MS)
}

fn no_offer() -> HandlerError {
    HandlerError::new(
        "lease_handback_not_requested",
        "there is no handback on this watch",
    )
}

fn lease_gen_moved() -> HandlerError {
    HandlerError::new(
        "epoch_moved",
        "the local role lease generation no longer matches",
    )
}

pub(super) fn next_gen(current: i64, high_water: i64) -> Result<i64, HandlerError> {
    current
        .max(high_water)
        .checked_add(1)
        .ok_or_else(|| HandlerError::new("record_invalid", "role generation is exhausted"))
}

fn change(
    step: &'static str,
    prior: &Observation,
    local: &str,
    high_water: i64,
) -> Result<Change, HandlerError> {
    let writer_ep = prior
        .local_episode
        .ok_or_else(|| HandlerError::new("hub_not_ready", "local membership is not ready"))?;
    let gen = if matches!(step, ACQUIRE | TRANSFER) {
        next_gen(prior.gen(), high_water)?
    } else {
        prior.gen()
    };
    Ok(Change {
        request_key: format!("role:{}", crate::hub_write::new_op_id()?),
        step,
        expected: prior.revision,
        writer_ep,
        body: Record::new(local, writer_ep, gen, step == RELEASE),
        vacancy_preference: None,
    })
}

impl Leases {
    async fn drive(
        &self,
        handler: &ProjectsHandler,
        role: &str,
        client: &Client,
        mut controls: mpsc::Receiver<Control>,
        notices: watch::Sender<View>,
        mut local_gen: Option<i64>,
    ) -> Result<(), HandlerError> {
        let mut installed = self.backend.subscribe();
        loop {
            let backend = installed.borrow_and_update().clone();
            if let Some(backend) = backend.filter(|_| !handler.health.replacement.is_active()) {
                local_gen = None;
                tokio::select! {
                    result = self.run_candidate(role, client, backend.as_ref(), &mut controls, &notices) => return result,
                    _ = async {
                        tokio::select! {
                            _ = installed.changed() => {},
                            _ = handler.health.replacement.changed.notified() => {},
                        }
                    } => {
                        let gen = notices.borrow().gen;
                        notices.send_replace(View { gen, ..View::default() });
                    }
                }
            } else {
                let next_pass = Instant::now() + Duration::from_millis(RENEW_MS);
                let now = self.now();
                let next = handler
                    .local_role_view(role, now, &mut local_gen, &client.watch_open)
                    .await?;
                let current = *notices.borrow();
                let due = current
                    .until_ms
                    .map_or(now, |until| until.saturating_sub(ACT_MS - RENEW_MS));
                if next.gen != current.gen
                    || next.until_ms.is_some() != current.until_ms.is_some()
                    || (next.until_ms.is_some()
                        && now >= due
                        && client.awaiting.lock().unwrap().is_none())
                {
                    notices.send_replace(next);
                }
                #[cfg(test)]
                self.local_pass_complete.notify_waiters();
                tokio::select! {
                    request = controls.recv() => {
                        if let Some(request) = request {
                            if request.yielding {
                                let _ = request.reply.send(Err(no_offer()));
                                continue;
                            }
                            let result = if next.gen == request.gen && next.until_ms.is_some() {
                                Ok(true)
                            } else {
                                Err(HandlerError::new("epoch_moved", "the local role lease generation no longer matches"))
                            };
                            let _ = request.reply.send(result);
                            return Ok(());
                        }
                    }
                    _ = installed.changed() => {}
                    _ = handler.health.replacement.changed.notified() => {}
                    _ = tokio::time::sleep_until(next_pass) => {}
                }
            }
        }
    }

    async fn run_candidate(
        &self,
        role: &str,
        client: &Client,
        backend: &dyn Backend,
        controls: &mut mpsc::Receiver<Control>,
        notices: &watch::Sender<View>,
    ) -> Result<(), HandlerError> {
        let (link, membership) = backend.link_events();
        let local = backend.local_box();
        let mut last_seen = None;
        let mut pending: Option<Change> = None;
        let mut wait_revision = 0;
        let mut landed_at: u64 = 0;
        let mut trouble = Trouble::default();
        let mut renewal_due = 0;
        let mut retry_at = 0;
        let mut failed_since = None;
        let mut offered: Option<Preferred> = None;
        let mut expired_request: Option<(String, u64)> = None;
        let mut cleanup: Option<HandbackCleanup> = None;
        let mut signal_retry = 0;
        loop {
            // Register for readiness changes before reading the snapshot.
            let link_changed = link.notified();
            let members_changed = membership.notified();
            let now = self.now();
            let deadline = Instant::now() + Duration::from_secs(5);
            let current = backend.role(role, deadline).await?;
            let prior = *notices.borrow();
            let mut wake_at = None;
            let lapsed = prior.until_ms.is_some_and(|until| until <= now);
            if lapsed
                || (current.record.is_some() && !current.holder_current && prior.until_ms.is_some())
            {
                notices.send_replace(View {
                    gen: prior.gen,
                    ..View::default()
                });
            }
            if !current.ready || current.local_episode.is_none() {
                last_seen = None;
                if pending.as_ref().is_some_and(|op| op.step == ACQUIRE) {
                    pending = None;
                }
            } else {
                let preferred = backend.preferred(role, deadline).await?;
                let slot_free = current.holder_removed
                    || current
                        .record
                        .as_ref()
                        .is_none_or(|row| row.holder.is_none());
                let defer = preferred
                    .as_ref()
                    .filter(|p| slot_free && p.box_id != local);
                let identity = (current.watch, current.revision, defer.map(|p| p.revision));
                if last_seen.is_none_or(|(prior, _)| prior != identity) {
                    last_seen = Some((identity, now));
                    if link_lost(failed_since, now) {
                        // The watch delivered something new, so the hub is
                        // probably back. Don't wait out the slower probe.
                        retry_at = now;
                    }
                    failed_since = None;
                }
                let mine = current.own(local);
                let high_water = backend.role_high_water(role, deadline).await?;
                let needs_new_gen = mine && current.gen() < high_water;
                let visible_gen = current.gen().max(high_water);
                if !mine || current.gen() != prior.gen {
                    offered = None;
                }
                notices.send_if_modified(|view| {
                    if visible_gen == view.gen
                        && ((mine && !needs_new_gen) || view.until_ms.is_none())
                    {
                        return false;
                    }
                    *view = View {
                        gen: visible_gen,
                        ..View::default()
                    };
                    true
                });
                let count_done = last_seen.unwrap().1.saturating_add(LEASE_MS);
                if current.revision < wait_revision && trouble.waiting != wait_revision {
                    // A write that just landed is still on its way through the
                    // watch. Only report one that holds up a renewal.
                    let report_at = renewal_due.max(landed_at.saturating_add(WATCH_LAG_MS));
                    if now >= report_at {
                        trouble.waiting(self, role, current.revision, wait_revision);
                    } else {
                        wake_at = Some(report_at);
                    }
                }
                if current.revision >= wait_revision
                    && client.awaiting.lock().unwrap().is_none()
                    && *client.view.lock().unwrap() == *notices.borrow()
                {
                    let can_acquire = needs_new_gen
                        || (slot_free && defer.is_none())
                        || (!mine && (slot_free || current.holder_current) && now >= count_done);
                    if pending.as_ref().is_some_and(|op| match op.step {
                        RENEW => !mine || current.gen() != op.body.gen,
                        ACQUIRE => !can_acquire || op.expected != current.revision,
                        _ => false,
                    }) {
                        pending = None;
                        expired_request = None;
                    }
                    let due = if pending.is_some() || can_acquire {
                        Some(retry_at)
                    } else if mine {
                        Some(renewal_due.max(retry_at))
                    } else if slot_free || current.holder_current {
                        Some(count_done.max(retry_at))
                    } else {
                        None
                    };
                    if due.is_some_and(|time| now >= time) {
                        if pending.is_none() {
                            let mut next = change(
                                if mine && !needs_new_gen {
                                    RENEW
                                } else {
                                    ACQUIRE
                                },
                                &current,
                                local,
                                high_water,
                            )?;
                            if slot_free {
                                next.vacancy_preference = Some(defer.map_or(0, |p| p.revision));
                            }
                            pending = Some(next);
                            if let Some(previous) = preferred.as_ref().filter(|p| {
                                !mine
                                    && current.record.as_ref().is_some_and(|r| {
                                        r.holder.as_deref() == Some(p.box_id.as_str())
                                    })
                            }) {
                                let deadline = Instant::now() + Duration::from_secs(5);
                                expired_request = backend
                                    .read_handback_revision(role, &previous.box_id, deadline)
                                    .await
                                    .ok()
                                    .flatten()
                                    .map(|revision| (previous.box_id.clone(), revision));
                            }
                        }
                        let op = pending.as_ref().unwrap();
                        let (step, gen) = (op.step, op.body.gen);
                        match backend
                            .write(role, op, Instant::now() + Duration::from_secs(5))
                            .await
                        {
                            Ok(confirmed) => {
                                wait_revision = confirmed.revision;
                                landed_at = self.now();
                                trouble.write_landed();
                                failed_since = None;
                                retry_at = 0;
                                pending = None;
                                if step == RENEW {
                                    let read_back = backend.role(role, deadline).await?;
                                    if read_back.ready
                                        && read_back.own(local)
                                        && read_back.gen() == gen
                                    {
                                        let sent =
                                            confirmed.sent_ms.filter(|sent| *sent <= self.now());
                                        renewal_due = sent.unwrap_or(now).saturating_add(RENEW_MS);
                                        if let Some(until) = sent
                                            .and_then(|sent| sent.checked_add(ACT_MS))
                                            .filter(|until| *until > self.now())
                                        {
                                            notices.send_replace(View {
                                                gen,
                                                until_ms: Some(until),
                                                handback: offered.is_some(),
                                            });
                                            trouble.granted(self, role, gen, confirmed.revision);
                                        }
                                    }
                                } else {
                                    // Acquisition alone never gives an acting window.
                                    renewal_due = 0;
                                    cleanup = expired_request.take().map(|(box_id, revision)| {
                                        HandbackCleanup {
                                            box_id,
                                            revision,
                                            read_only: false,
                                        }
                                    });
                                }
                            }
                            Err(error) => {
                                trouble.write_failed(self, role, step, &error);
                                if matches!(
                                    error.code.as_str(),
                                    "hub_unavailable" | "hub_write_unsettled"
                                ) {
                                    failed_since.get_or_insert(now);
                                } else {
                                    pending = None;
                                    expired_request = None;
                                }
                                let failed_at = self.now();
                                retry_at = failed_at.saturating_add(RETRY_MS);
                                if link_lost(failed_since, retry_at) {
                                    retry_at = failed_at.saturating_add(PROBE_MS);
                                }
                            }
                        }
                        wake_at = Some(retry_at);
                    } else {
                        wake_at = due;
                    }
                }
                // Write or clear this computer's hand-back request whether or not the
                // module has acknowledged its last notice: a waiting candidate may have
                // no acting window, so it has nothing to acknowledge yet.
                if current.revision >= wait_revision && !link_lost(failed_since, now) {
                    let own_request = backend.handback(role, local, deadline).await?;
                    let wants_handback = !mine
                        && current.holder_current
                        && preferred.as_ref().is_some_and(|p| p.box_id == local);
                    let update_request = if wants_handback {
                        own_request
                            .as_ref()
                            .is_none_or(|request| request.gen != current.gen())
                    } else {
                        own_request.is_some()
                    };
                    if cleanup.is_some() || update_request {
                        if now >= signal_retry {
                            let deadline = Instant::now() + Duration::from_secs(5);
                            if let Some(stale) = &mut cleanup {
                                let mut done = false;
                                if !stale.read_only {
                                    match backend
                                        .delete_handback(
                                            role,
                                            &stale.box_id,
                                            stale.revision,
                                            deadline,
                                        )
                                        .await
                                    {
                                        Ok(()) => done = true,
                                        Err(error) if error.code == "hub_write_superseded" => {
                                            done = true
                                        }
                                        Err(error) if error.code == "hub_write_unsettled" => {
                                            stale.read_only = true
                                        }
                                        Err(_) => {}
                                    }
                                }
                                if stale.read_only {
                                    // The unanswered delete may still land. Do not issue
                                    // the same guarded delete with a new request key.
                                    done = match backend
                                        .read_handback_revision(role, &stale.box_id, deadline)
                                        .await
                                    {
                                        Ok(None) => true,
                                        Ok(Some(current)) => current > stale.revision,
                                        Err(_) => false,
                                    };
                                }
                                if done {
                                    cleanup = None;
                                }
                            } else if wants_handback {
                                let _ = backend.put_handback(role, current.gen(), deadline).await;
                            } else if let Some(request) = own_request {
                                let _ = backend
                                    .delete_handback(role, local, request.revision, deadline)
                                    .await;
                            }
                            signal_retry = self.now().saturating_add(RETRY_MS);
                        }
                        wake_at = Some(wake_at.map_or(signal_retry, |at| at.min(signal_retry)));
                    }
                }
                if mine
                    && offered.is_none()
                    && current.revision >= wait_revision
                    && client.awaiting.lock().unwrap().is_none()
                    && *client.view.lock().unwrap() == *notices.borrow()
                {
                    if let Some(target) = preferred.filter(|p| p.box_id != local) {
                        if backend
                            .handback(role, &target.box_id, deadline)
                            .await?
                            .is_some_and(|request| {
                                request.gen == current.gen() && request.episode == target.episode
                            })
                        {
                            let announced = notices.send_if_modified(|view| {
                                if view.until_ms.is_some_and(|until| until > self.now()) {
                                    view.handback = true;
                                    true
                                } else {
                                    false
                                }
                            });
                            if announced {
                                offered = Some(target);
                            }
                        }
                    }
                }
            }
            if prior.until_ms.is_some() && notices.borrow().until_ms.is_none() {
                trouble.lapsed(self, role, prior.gen, current.revision, wait_revision);
            }
            if let Some(until) = prior.until_ms.filter(|_| !lapsed) {
                wake_at = Some(wake_at.map_or(until, |at| at.min(until)));
            }
            tokio::select! {
                biased;
                request = controls.recv() => {
                    if let Some(request) = request {
                        if request.yielding {
                            let result = match offered.as_ref() {
                                Some(target) => self.transfer(backend, role, request.gen, wait_revision, target).await,
                                None => Err(no_offer()),
                            };
                            let result = match result {
                                Ok(Some(revision)) => {
                                    offered = None;
                                    pending = None;
                                    wait_revision = revision;
                                    landed_at = self.now();
                                    let stopped = View { gen: request.gen, ..View::default() };
                                    *client.view.lock().unwrap() = stopped;
                                    notices.send_replace(stopped);
                                    Ok(true)
                                }
                                Ok(None) => {
                                    offered = None;
                                    pending = None;
                                    renewal_due = 0;
                                    // Confirm a new renewal before extending the deadline.
                                    let mut view = *notices.borrow();
                                    view.handback = false;
                                    let observed = backend.role(role, deadline).await?;
                                    if observed.ready && observed.own(local) && observed.gen() == request.gen {
                                        let renewal = change(RENEW, &observed, local, 0)?;
                                        let deadline = Instant::now() + Duration::from_secs(5);
                                        match backend.write(role, &renewal, deadline).await {
                                            Ok(confirmed) => {
                                                wait_revision = confirmed.revision;
                                                landed_at = self.now();
                                                trouble.write_landed();
                                                if let Some(sent) = confirmed.sent_ms.filter(|sent| *sent <= self.now()) {
                                                    renewal_due = sent.saturating_add(RENEW_MS);
                                                    let until = sent.saturating_add(ACT_MS);
                                                    view.until_ms = (until > self.now()).then_some(until);
                                                    if view.until_ms.is_some() {
                                                        trouble.granted(self, role, request.gen, confirmed.revision);
                                                    }
                                                }
                                            }
                                            Err(error) => trouble.write_failed(self, role, renewal.step, &error),
                                        }
                                    }
                                    notices.send_replace(view);
                                    Ok(false)
                                }
                                Err(error) => {
                                    if error.code == "hub_write_unsettled" {
                                        // A same-generation renewal must win the revision
                                        // before the module can safely resume acting.
                                        pending = None;
                                        renewal_due = 0;
                                        let stopped = View { gen: request.gen, ..View::default() };
                                        *client.view.lock().unwrap() = stopped;
                                        notices.send_replace(stopped);
                                    }
                                    Err(error)
                                }
                            };
                            let _ = request.reply.send(result);
                            continue;
                        }
                        let result = self.release(backend, role, request.gen, wait_revision, client).await.map(|()| true);
                        let _ = request.reply.send(result);
                        // A clean stop never turns back into a candidate, even
                        // if the hub could not confirm the release.
                        return Ok(());
                    }
                }
                _ = client.changed.notified() => {}
                _ = link_changed => {}
                _ = members_changed => {}
                _ = async {
                    if let Some(at) = wake_at {
                        tokio::time::sleep(Duration::from_millis(at.saturating_sub(self.now()))).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {}
            }
        }
    }

    async fn transfer(
        &self,
        backend: &dyn Backend,
        role: &str,
        gen: i64,
        wait_revision: u64,
        target: &Preferred,
    ) -> Result<Option<u64>, HandlerError> {
        let deadline = Instant::now() + Duration::from_secs(5);
        let current = backend.role(role, deadline).await?;
        if !current.own(backend.local_box()) || current.gen() != gen {
            return Err(lease_gen_moved());
        }
        if !current.ready || current.revision < wait_revision {
            return Err(HandlerError::new(
                "hub_not_ready",
                "role watch is not current",
            ));
        }
        if !backend.reread_offer(role, target, gen, deadline).await? {
            return Ok(None);
        }
        let mut transfer = change(
            TRANSFER,
            &current,
            backend.local_box(),
            backend.role_high_water(role, deadline).await?,
        )?;
        transfer.body.holder = Some(target.box_id.clone());
        transfer.body.holder_ep = target.episode;
        backend
            .write(role, &transfer, deadline)
            .await
            .map(|landed| Some(landed.revision))
    }

    async fn release(
        &self,
        backend: &dyn Backend,
        role: &str,
        gen: i64,
        wait_revision: u64,
        client: &Client,
    ) -> Result<(), HandlerError> {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let current = backend.role(role, deadline).await?;
            if !current.ready {
                return Err(HandlerError::new(
                    "hub_not_ready",
                    "there is no live role watch on the hub",
                ));
            }
            if !current.own(backend.local_box()) || current.gen() != gen {
                return Err(HandlerError::new(
                    "epoch_moved",
                    "the local role lease generation no longer matches",
                ));
            }
            if current.revision >= wait_revision {
                let op = change(RELEASE, &current, backend.local_box(), 0)?;
                backend.write(role, &op, deadline).await?;
                return Ok(());
            }
            tokio::time::timeout_at(deadline, client.changed.notified())
                .await
                .map_err(|_| {
                    HandlerError::new("hub_not_ready", "role watch did not see the last renewal")
                })?;
        }
    }
}

fn decode<T: serde::de::DeserializeOwned>(params: Value) -> Result<T, HandlerError> {
    serde_json::from_value(params)
        .map_err(|error| HandlerError::new("invalid_request", error.to_string()))
}

impl ProjectsHandler {
    async fn local_role_view(
        &self,
        role: &str,
        now: u64,
        grant: &mut Option<i64>,
        watch_open: &Arc<AtomicBool>,
    ) -> Result<View, HandlerError> {
        if self.health.replacement.is_active() {
            *grant = None;
            return Ok(View::default());
        }
        if self.hub_backend_selected() || self.admit_store_write().is_err() {
            return Ok(View::default());
        }
        let role = role.to_owned();
        let prior = *grant;
        let watch_open = Arc::clone(watch_open);
        #[cfg(test)]
        let before_local_refresh = self.role_leases.before_local_refresh.clone();
        let decision = self
            .served_hub_sql()
            .run(
                Instant::now() + Duration::from_secs(5),
                "local_role_view",
                move |store| {
                    #[cfg(test)]
                    if let Some(hook) = before_local_refresh.filter(|_| prior.is_some()) {
                        hook();
                    }
                    if store
                        .active_replacement()
                        .is_some_and(|row| row.is_fence_active())
                    {
                        return Ok((View::default(), None));
                    }
                    let local = |gen| View {
                        gen,
                        until_ms: Some(now.saturating_add(ACT_MS)),
                        handback: false,
                    };
                    let state = store.identity_log_status()?.state;
                    if state == "disabled"
                        || (role.starts_with("dreamer.")
                            && matches!(state.as_str(), "enabled" | "enabling" | "joining"))
                    {
                        let high_water = store.role_gen_high_water(&role)?;
                        let next = match prior {
                            Some(gen) if gen >= high_water => Some(gen),
                            _ => store.grant_local_role_gen(&role, || {
                                watch_open.load(Ordering::Acquire)
                            })?,
                        };
                        return Ok((next.map_or_else(View::default, local), next));
                    }
                    Ok((View::default(), None))
                },
            )
            .await;
        match decision {
            Ok((view, next)) => {
                *grant = next;
                Ok(view)
            }
            Err(error)
                if matches!(error.code.as_str(), "hub_sql_timeout" | "store_unavailable") =>
            {
                Err(error)
            }
            Err(_) => Ok(View::default()),
        }
    }

    /// The module a route speaks for, when it may hold role leases at all:
    /// only an unscoped local route bound to a reserved module principal.
    fn lease_module(&self, key: RouteKey) -> Option<String> {
        let admission = self.admission_for(key);
        match admission.principal {
            Some(Principal::Reserved { module_id }) if admission.is_unscoped_local() => {
                Some(module_id)
            }
            _ => None,
        }
    }

    fn admit_lease_role(&self, role: &str, key: RouteKey) -> Result<(), HandlerError> {
        if !valid_role(role) {
            return Err(HandlerError::new("invalid_request", "invalid role name"));
        }
        match self.lease_module(key) {
            Some(module) => self.role_leases.admit(&module, role),
            None => Err(HandlerError::new(
                "caller_forbidden",
                "only the module assigned to this role may open or control its lease",
            )),
        }
    }

    /// Starts reading role declarations from the daemon's `catalog.list`
    /// through the module's own daemon connection, refreshed on the daemon's
    /// catalog change signal.
    pub(crate) fn start_role_declarations(&self) {
        self.role_leases.read_declarations(
            self.participant_discovery.clone(),
            self.provider_resolver.catalog_changes(),
        );
    }

    /// Admits a new `role.lease` watch. A module refused by the declarations
    /// on hand gets one fresh catalog read first, bounded by
    /// `DECLARATION_OPEN_WAIT`, so a module that has just started or just
    /// changed its declaration isn't refused by an older read. Acks, releases
    /// and yields never wait for a read.
    pub(super) async fn open_role_lease_watch(
        &self,
        params: Value,
        key: RouteKey,
    ) -> Result<String, HandlerError> {
        match self.admit_role_lease_watch(params.clone(), key) {
            Err(error)
                if error.code == "caller_forbidden"
                    && self.role_leases.reads_declarations()
                    && self.lease_module(key).is_some() =>
            {
                let _ = tokio::time::timeout(
                    DECLARATION_OPEN_WAIT,
                    self.role_leases.refresh_declarations(),
                )
                .await;
                self.admit_role_lease_watch(params, key)
            }
            result => result,
        }
    }

    pub(super) fn admit_role_lease_watch(
        &self,
        params: Value,
        key: RouteKey,
    ) -> Result<String, HandlerError> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Request {
            role: String,
        }
        let request: Request = decode(params)?;
        self.admit_lease_role(&request.role, key)?;
        Ok(request.role)
    }

    pub(super) fn ack_role_lease(
        &self,
        params: Value,
        key: RouteKey,
    ) -> Result<Vec<u8>, HandlerError> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Request {
            role: String,
            seq: u64,
        }
        let request: Request = decode(params)?;
        self.admit_lease_role(&request.role, key)?;
        let client = self.role_leases.client(
            &request.role,
            key,
            &format!("op=ack requested_seq={}", request.seq),
        )?;
        let mut awaiting = client.awaiting.lock().unwrap();
        if awaiting
            .is_some_and(|(seq, deadline)| request.seq == seq && self.role_leases.now() < deadline)
        {
            *awaiting = None;
            client.acked.notify_one();
            client.changed.notify_one();
            return encode_result(json!({"acknowledged":true}));
        }
        self.role_leases.warn(&format!("control_refused role={:?} channel={} epoch={} op=ack requested_seq={} reason=lease_ack_stale", request.role, key.0, key.1, request.seq));
        Err(HandlerError::new(
            "lease_ack_stale",
            "no matching role lease notice is awaiting ack",
        ))
    }

    pub(super) async fn release_role_lease(
        &self,
        params: Value,
        key: RouteKey,
    ) -> Result<Vec<u8>, HandlerError> {
        self.control_role_lease(params, key, false).await
    }

    pub(super) async fn yield_role_lease(
        &self,
        params: Value,
        key: RouteKey,
    ) -> Result<Vec<u8>, HandlerError> {
        self.control_role_lease(params, key, true).await
    }

    async fn control_role_lease(
        &self,
        params: Value,
        key: RouteKey,
        yielding: bool,
    ) -> Result<Vec<u8>, HandlerError> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Request {
            role: String,
            gen: i64,
        }
        let request: Request = decode(params)?;
        self.admit_lease_role(&request.role, key)?;
        let client = self.role_leases.client(
            &request.role,
            key,
            &format!(
                "op={} requested_gen={}",
                if yielding { "yield" } else { "release" },
                request.gen
            ),
        )?;
        let view = *client.view.lock().unwrap();
        if view.gen != request.gen || view.until_ms.is_none() {
            return Err(HandlerError::new(
                "epoch_moved",
                "this watch has not held the specified role generation",
            ));
        }
        if yielding
            && (!view.handback
                || !view
                    .until_ms
                    .is_some_and(|until| self.role_leases.now() < until))
        {
            return Err(no_offer());
        }
        let (reply, result) = oneshot::channel();
        let closed = || {
            HandlerError::new(
                "stream_closed",
                "the role lease watch ended before the control request confirmed",
            )
        };
        client
            .control
            .try_send(Control {
                gen: request.gen,
                yielding,
                reply,
            })
            .map_err(|error| {
                if matches!(error, mpsc::error::TrySendError::Full(_)) {
                    HandlerError::new(
                        if yielding {
                            "lease_yield_pending"
                        } else {
                            "lease_release_pending"
                        },
                        "a lease control request is already pending on this watch",
                    )
                } else {
                    closed()
                }
            })?;
        let done = result.await.map_err(|_| closed())??;
        encode_result(if yielding {
            json!({"yielded":done})
        } else {
            json!({"released":done})
        })
    }

    #[cfg(test)]
    pub(super) async fn serve_role_lease(
        &self,
        transport: &impl WatchTransport,
        role: String,
        key: RouteKey,
    ) -> Result<(), HandlerError> {
        self.serve_role_lease_with_end(transport, role, key, Arc::default())
            .await
    }

    pub(super) async fn serve_role_lease_with_end(
        &self,
        transport: &impl WatchTransport,
        role: String,
        key: RouteKey,
        end: Arc<Mutex<WatchEnd>>,
    ) -> Result<(), HandlerError> {
        let (release, releases) = mpsc::channel(1);
        let module = self.lease_module(key);
        let (client, registration) =
            self.role_leases
                .register(role.clone(), key, module, release, end.clone())?;
        // Declarations read between this watch's admission and its
        // registration were checked against the open watches before this one
        // was listed, so check them here. Before the first read nothing can
        // have changed since admission.
        if self.role_leases.declarations.lock().unwrap().loaded() {
            if let Err(error) = self.admit_lease_role(&role, key) {
                *end.lock().unwrap() = WatchEnd::DeclarationWithdrawn;
                return Err(error);
            }
        }
        let mut local_gen = None;
        let initial = if self.role_leases.backend.borrow().is_some() {
            View::default()
        } else {
            self.local_role_view(
                &role,
                self.role_leases.now(),
                &mut local_gen,
                &client.watch_open,
            )
            .await?
        };
        let (source, views) = watch::channel(initial);
        #[cfg(test)]
        if let Some(sample) = self.role_leases.sample_views.get(&role) {
            return self
                .role_leases
                .notices(transport, &client, registration, sample.clone())
                .await;
        }
        tokio::select! {
            biased;
            () = async {
                client.withdrawn.notified().await;
                // Record the reason before the registration below is dropped.
                *end.lock().unwrap() = WatchEnd::DeclarationWithdrawn;
            } => Ok(()),
            result = self.role_leases.notices(transport, &client, registration, views) => result,
            result = self.role_leases.drive(self, &role, &client, releases, source, local_gen) => result,
        }
    }
}
