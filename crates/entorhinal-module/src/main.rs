#![deny(unsafe_code)]

//! The supervised `ck-entorhinal` module.
//!
//! `subc-client-rs` owns the HELLO, HELLO_ACK, route binding, health control, and
//! frame lifecycle. This binary only supplies the manifest and domain handler.

use std::collections::{BTreeMap, HashMap};
use std::{
    io::{self, Write},
    path::{Path, PathBuf},
    process::ExitCode,
    sync::{
        atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicU8, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

use async_trait::async_trait;
use cortexkit_cli_output::{errln, Report};
use cortexkit_store_types::StorageDescriptor;
#[cfg(test)]
use cortexkit_store_types::{Isolation, StorageBackend};
use entorhinal_core::{
    workspace_approval::{self, WorkspaceApprovalRequest},
    RegistryError, RegistryStore, SeedImportRequest, SetWorkspaceRootRequest,
    UpgradeImplicitRequest, WorkspaceAssignmentRequest,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_client_rs::{
    BindDecision, HandlerOutcome, HealthReport, HealthStatus, ModuleHandler, RequestCtx,
    RouteBindRequest, RouteHandle,
};
use subc_protocol::{
    manifest::{
        build_provenance_from_source, BuildGitShaAbsenceReason, BuildGitShaSource,
        CapabilityDeclarations, Concurrency, GitTreeState, ManagementOperation,
        ManagementOperationKind, ManifestProvenance, ModuleManifest, OperationDelivery,
        ProviderRole,
    },
    scope::{
        FederatedAttributes, FederatedPeerClass, ParentState, ScopeKind, ScopeStamp,
        BIND_NO_PROJECT_CAPABILITY,
    },
    ModuleHelloAckBody, Principal, PROTOCOL_VERSION,
};

// The id the daemon serves this module under, and the LAST of three names to be
// reconciled: the repo and binary became `entorhinal` in the fleet rename wave
// while this constant stayed `projects`, so a consumer that guessed either of
// the other two dialled a module that does not exist.
//
// Changed before first run, deliberately. The daemon derives the module's store
// path from this id, so the first launch mints a directory and the rename stops
// being free from then on -- it becomes a data migration. This module has never
// been deployed, which is the only reason a one-line change is sufficient.
const MODULE_ID: &str = "entorhinal";
const DEFAULT_STORAGE_NAMESPACE: &str = "default";

mod agent_ops;
mod agent_reads;
mod agent_requests;
mod agents_ever_here;
mod archive_ops;
mod archive_targets;
mod bus_changes;
mod bus_health;
mod catalog_agent;
mod catalog_app_install;
mod catalog_auto_updates;
mod catalog_blob;
mod catalog_browse;
mod catalog_builtin;
mod catalog_card_status;
mod catalog_consumer;
mod catalog_hire;
mod catalog_install_target;
mod catalog_installed;
mod catalog_member;
mod catalog_network;
mod catalog_ops;
mod catalog_poll;
mod catalog_publish;
mod catalog_retired;
mod catalog_seed;
mod catalog_sql;
mod catalog_trust;
mod catalog_use;
mod catch_up;
mod claims;
mod cli;
mod device_removed;
mod doctor;
#[cfg(test)]
mod fake_registry;
mod fleet_epoch_current;
mod folder_presence;
mod grant_revokes;
mod liveness_bus;
mod mail_assignments;
mod paired_app;
mod phone_question;
mod project_folder;
mod replacement_watch;
mod restore_cli;
mod restore_ops;
// Agent write execution asks for consent while holding the caller's tool call,
// before committing any authorized mutation.
#[allow(dead_code)]
mod consent;
#[cfg(test)]
mod consent_card_picks_samples;
#[allow(dead_code)]
mod consent_client;
mod current_directory;
// Agent moves open engram's session-door route lazily so reads and startup
// continue to work while engram is unavailable.
mod cut_release;
#[allow(dead_code)]
mod door_client;
mod enable;
#[cfg(test)]
mod fake_cingulate;
#[cfg(test)]
mod fake_daemon;
#[cfg(test)]
#[allow(dead_code)]
mod fake_door;
#[cfg(test)]
#[allow(dead_code)]
mod fake_participant;
mod fleet_record;
mod hub_epoch;
mod hub_identity_log;
mod hub_join;
mod hub_leave;
mod hub_membership;
mod hub_move;
mod hub_moves;
mod hub_reconcile;
mod hub_recovery;
mod hub_residence;
mod hub_setup_health;
mod hub_switch;
// The hub backend starts this transport only when the store selects it.
#[allow(dead_code)]
mod hub_transport;
mod hub_write;
mod incarnation;
mod late_import;
#[allow(dead_code)]
mod log_client;
mod member;
mod memory_context;
mod move_admission;
mod move_driver;
mod move_ops;
mod move_readiness;
mod move_receiver;
mod move_source;
mod project_kind;
mod project_pack;
mod project_remove;
mod record_creation;
mod register_many;
mod relocate_root;
mod user_profile;
// Participant calls are invoked by the move driver, not at module startup.
mod current_sessions;
#[allow(dead_code)]
mod participant_client;
#[cfg(test)]
mod participant_client_aft_samples_tests;
#[cfg(test)]
mod participant_client_broca_archive_samples_tests;
#[cfg(test)]
mod participant_client_broca_busy_run_id_samples_tests;
#[cfg(test)]
mod participant_client_broca_move_with_parts_samples_tests;
#[cfg(test)]
mod participant_client_cerebellum_archive_samples_tests;
#[cfg(test)]
mod participant_client_mc_archive_v1_1_samples_tests;
#[cfg(test)]
mod participant_client_prefrontal_archive_samples_tests;
#[cfg(test)]
mod participant_client_prefrontal_busy_detail_samples_tests;
#[cfg(test)]
mod participant_client_prefrontal_end_account_wait_samples_tests;
#[cfg(test)]
mod participant_client_prefrontal_samples_tests;
#[cfg(test)]
mod participant_client_thalamus_samples_tests;
#[cfg(test)]
mod participant_client_thalamus_v3_samples_tests;
#[cfg(test)]
mod participant_client_thalamus_v4_samples_tests;
// The move driver uses discovery on admission, not at module startup.
mod head_handover;
#[allow(dead_code)]
mod participant_discovery;
mod permissions;
mod retired_chats;
mod role_leases;
mod roles;
mod root_maintenance;
#[cfg(test)]
mod served_vectors;
mod session_move;
mod session_upkeep;
mod sessions;
mod shared_write;
#[cfg(test)]
mod sharing_baselines;
mod store_damage;
mod store_open;
#[cfg(test)]
mod store_open_tests;
mod store_origin;
mod tool_provider;
mod watches;
mod write_admission;
use shared_write::placement_confirmation;
use write_admission::SELF_ADMITTED_METHODS;
#[cfg(test)]
mod two_machine_acceptance;

#[cfg(test)]
fn install_test_tls_provider() {
    // The test harness calls client builders without running main.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

// PARSE ARGV BEFORE ACTING ON IT.
//
// `ck` dispatches an unknown domain to `ck-<domain>` on PATH, so `ck entorhinal
// list` arrives here as argv. Serving is therefore reachable ONLY from empty
// argv, which is how the supervisor spawns it; anything else is answered and
// exits. Without the split, a mistyped operator command would fall through to
// `serve`, claim the module's identity against the daemon, and sit there
// looking healthy while doing nothing the operator asked for.
fn main() -> ExitCode {
    let mut args = std::env::args_os();
    if args.nth(1).is_some_and(|verb| verb == "doctor") {
        return doctor::run(&args.collect::<Vec<_>>());
    }
    if std::env::args_os()
        .nth(1)
        .is_some_and(|verb| verb == "restore")
    {
        return restore_cli::run(&std::env::args_os().skip(2).collect::<Vec<_>>());
    }
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let module_started_at = Instant::now();
    // The user-facing command surface is `ck projects`, `ck workspaces` and `ck agents`,
    // which `ck` runs as `ck-projects` / `ck-workspaces` / `ck-agents`: links to this
    // binary in CortexKit's bin folder. argv[0] selects the face; the module identity (ck-entorhinal)
    // never appears in an operator's vocabulary. One binary rather than four
    // because the faces share every line of transport, rendering, and parse
    // machinery, and a shared binary cannot drift from itself.
    let arguments = match unicode_arguments(std::env::args_os()) {
        Ok(arguments) => arguments,
        Err(error) => {
            errln!("{error}");
            return ExitCode::from(64);
        }
    };
    let face = cli::face_from_argv0(arguments.first().map(String::as_str));
    let arguments: Vec<String> = arguments.into_iter().skip(1).collect();
    match cli::parse(face, &arguments) {
        cli::Invocation::Report(text) => output_status(write_report(io::stdout().lock(), &text)),
        // Refusals go to stderr and exit nonzero. A mistyped flag that exits 0
        // reports success for a command that never ran, which any wrapper
        // checking the status code would believe.
        cli::Invocation::Refuse(text) => {
            errln!("{text}");
            ExitCode::from(64)
        }
        cli::Invocation::Command(command) => cli::run(command),
        cli::Invocation::Manifest => match printed_manifest() {
            Ok(json) => output_status(write_document(io::stdout().lock(), json.as_bytes())),
            Err(error) => {
                errln!("ck-entorhinal: cannot serialize the manifest: {error}");
                ExitCode::FAILURE
            }
        },
        cli::Invocation::Module => {
            // Module mode logs through the fleet logger (dated segments under
            // the module's data dir, read by `ck module logs entorhinal`). The
            // CLI faces above print to stdout/stderr because that IS their
            // output. The logger needs SUBC_MODULE_ID from the supervisor's
            // spawn environment; a hand-launched module has none, and this
            // stderr line is the only place a refusal can go before a logger
            // exists.
            let _logger = match cortexkit_log::init_from_env() {
                Ok(handle) => handle,
                Err(error) => {
                    errln!("ck-entorhinal: cannot start the fleet logger: {error}");
                    return ExitCode::FAILURE;
                }
            };
            tracing::info!("entorhinal module starting");
            match serve_module(module_started_at) {
                Ok(()) => ExitCode::SUCCESS,
                Err(error) => report_module_exit(error, &mut io::stderr()),
            }
        }
    }
}

fn write_report(writer: impl Write, text: &str) -> io::Result<()> {
    let mut report = Report::new(writer);
    writeln!(report, "{text}")?;
    report.flush()
}

fn write_document(mut writer: impl Write, bytes: &[u8]) -> io::Result<()> {
    writer.write_all(bytes)?;
    writer.write_all(b"\n")?;
    writer.flush()
}

fn output_status(result: io::Result<()>) -> ExitCode {
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            errln!("The output could not be written: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod cli_output_tests {
    use super::*;
    use std::io::ErrorKind;

    #[derive(Clone, Copy)]
    pub(crate) enum FailingWriter {
        Write(ErrorKind),
        Flush(ErrorKind),
    }

    impl Write for FailingWriter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            match self {
                Self::Write(kind) => Err((*kind).into()),
                Self::Flush(_) => Ok(bytes.len()),
            }
        }

        fn flush(&mut self) -> io::Result<()> {
            match self {
                Self::Write(_) => Ok(()),
                Self::Flush(kind) => Err((*kind).into()),
            }
        }
    }

    #[test]
    fn cli_help_version_and_domain_distinguish_pipe_closure_from_other_errors() {
        for args in [
            &["--help"][..],
            &["list", "--help"],
            &["--version"],
            &["--ck-domain"],
        ] {
            let args = args.iter().map(|arg| (*arg).into()).collect::<Vec<_>>();
            let cli::Invocation::Report(text) = cli::parse(cli::Face::Projects, &args) else {
                panic!("expected a report for {args:?}");
            };
            for fail in [FailingWriter::Write, FailingWriter::Flush] {
                assert_eq!(
                    output_status(write_report(fail(ErrorKind::BrokenPipe), &text)),
                    ExitCode::SUCCESS
                );
                assert_eq!(
                    output_status(write_report(fail(ErrorKind::Other), &text)),
                    ExitCode::FAILURE
                );
            }
        }
    }

    #[test]
    fn cli_manifest_requires_complete_output() {
        let json = printed_manifest().unwrap();
        for failure in [
            FailingWriter::Write(ErrorKind::BrokenPipe),
            FailingWriter::Flush(ErrorKind::BrokenPipe),
            FailingWriter::Flush(ErrorKind::Other),
        ] {
            assert_eq!(
                output_status(write_document(failure, json.as_bytes())),
                ExitCode::FAILURE
            );
        }
    }
}

/// Build the Tokio runtime the module serves on.
///
/// Every runtime worker and blocking-pool thread protects itself through
/// `protect_runtime_thread` before doing any other work, so no served read,
/// background task, or blocking SQL job ever runs unprotected. The hook is
/// installed here, at the one place the module builds its runtime, rather
/// than at each spawn site: Tokio owns those threads, so the builder is the
/// only place that reaches all of them.
fn build_module_runtime() -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .on_thread_start(protect_runtime_thread)
        .build()
}

/// Tokio `on_thread_start` hook: protect each runtime thread first.
///
/// A failure ends the process with a `ck-entorhinal:`-prefixed stderr line
/// instead of running unprotected. The hook returns nothing, so there is no
/// error to propagate; exiting is how a fatal startup failure is reported
/// from a thread the runtime owns.
fn protect_runtime_thread() {
    if let Err(error) = subc_os::protect_current_thread() {
        errln!("ck-entorhinal: cannot protect runtime thread: {error}");
        std::process::exit(1);
    }
}

fn serve_module(
    module_started_at: Instant,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Protect the main thread before building the runtime: it serves alongside
    // the workers once `block_on` is entered. A failure returns through the
    // module's usual fatal-startup path (`report_module_exit`), which prints
    // the stderr line and exits nonzero.
    subc_os::protect_current_thread()
        .map_err(|error| format!("cannot protect module thread: {error}"))?;
    let runtime = build_module_runtime()?;
    runtime.block_on(serve_module_async(module_started_at))
}

async fn serve_module_async(
    module_started_at: Instant,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let (handler, refusal, confirmer) = served_handler(module_started_at)?;
    let restore_connection = handler.1.clone();
    // The SDK reads `--subc` and `SUBC_MODULE_ID` exactly as `serve` does, but
    // returns the live handle. Install it before polling the serve future so no
    // request can need a confirmation before the confirmer has a connection.
    let (handle, serving) = subc_client_rs::serve_from_env_with_handle(manifest(), handler).await?;
    *restore_connection.lock().unwrap() = Some(handle.clone());
    confirmer.set_module_handle(handle);
    serve_until_refused(serving, &refusal).await?;
    Ok(())
}

/// Build the handler the module serves, as `serve_module` does: wrapped in
/// the one `Arc` the SDK holds, with its self-handle installed.
fn served_handler(
    module_started_at: Instant,
) -> Result<
    (
        ServedHandler,
        Arc<HelloRefusal>,
        Arc<agent_ops::DaemonConfirmer>,
    ),
    std::io::Error,
> {
    let handler = ProjectsHandler::new_with_start(module_started_at)?;
    let refusal = handler.hello_refusal.clone();
    let confirmer = Arc::new(agent_ops::DaemonConfirmer::new(
        handler.route_admissions.clone(),
    ));
    let handler = handler.with_operator_confirmer(confirmer.clone());
    Ok((handler.into_served(), refusal, confirmer))
}

/// The handler as the SDK serves it: the module's one `Arc` of
/// `ProjectsHandler`, which also points back to it weakly (`this`). A served
/// read upgrades that handle to run on the blocking pool with an owned
/// handler; `spawn_blocking` cannot borrow one.
struct ServedHandler(
    Arc<ProjectsHandler>,
    Arc<Mutex<Option<subc_client_rs::ModuleHandle>>>,
);

impl ProjectsHandler {
    fn into_served(self) -> ServedHandler {
        let handler = Arc::new(self);
        // A fresh handler has no self-handle yet, so this cannot fail.
        let _ = handler.this.set(Arc::downgrade(&handler));
        ServedHandler(handler, Arc::default())
    }
}

#[async_trait]
impl ModuleHandler for ServedHandler {
    async fn on_draining(
        &self,
        reason: subc_client_rs::RouteCloseReason,
        deadline: std::time::SystemTime,
    ) {
        self.0.on_draining(reason, deadline).await;
    }

    fn control_ops(&self) -> Vec<String> {
        self.0.control_ops()
    }

    async fn on_control_request(
        &self,
        op: &str,
        body: Value,
        cancel: tokio_util::sync::CancellationToken,
    ) -> Result<Value, subc_protocol::ErrorBody> {
        self.0.on_control_request(op, body, cancel).await
    }

    async fn handle(&self, ctx: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        self.0.handle(ctx, body).await
    }

    async fn on_bind(&self, request: &RouteBindRequest) -> BindDecision {
        self.0.on_bind(request).await
    }

    async fn on_route_gone(&self, handle: &RouteHandle) {
        self.0.on_route_gone(handle).await;
    }

    async fn on_hello_ack(&self, ack: &ModuleHelloAckBody) {
        self.0.on_hello_ack(ack).await;
        restore_cli::start_takeover(&self.0, &self.1, ack);
    }

    async fn health(&self) -> HealthReport {
        self.0.health().await
    }

    fn config_declaration(&self) -> Option<subc_client_rs::config::ConfigDeclareRequest> {
        self.0.config_declaration()
    }

    async fn config_review(
        &self,
        request: subc_client_rs::config::ConfigReviewRequest,
    ) -> subc_client_rs::config::ConfigReviewReply {
        self.0.config_review(request).await
    }

    async fn config_apply(
        &self,
        view: subc_client_rs::config::ConfigView,
    ) -> Result<(), Vec<String>> {
        self.0.config_apply(view).await
    }
}

fn unicode_arguments(
    args: impl IntoIterator<Item = std::ffi::OsString>,
) -> Result<Vec<String>, String> {
    args.into_iter()
        .map(|arg| {
            arg.into_string()
                .map_err(|_| "argument_not_unicode".to_owned())
        })
        .collect()
}

fn report_module_exit(
    error: impl std::fmt::Display,
    writer: &mut impl std::io::Write,
) -> std::process::ExitCode {
    tracing::error!("module exited: {error}");
    let _ = writeln!(writer, "ck-entorhinal: module exited: {error}");
    std::process::ExitCode::FAILURE
}

#[derive(Default)]
struct HelloRefusal {
    error: Mutex<Option<String>>,
    signal: tokio::sync::Notify,
}

async fn serve_until_refused<E: std::fmt::Display>(
    serve: impl std::future::Future<Output = Result<(), E>>,
    refusal: &HelloRefusal,
) -> Result<(), String> {
    tokio::select! {
        biased;
        _ = refusal.signal.notified() => Err(refusal.error.lock().unwrap_or_else(|e| e.into_inner()).clone().unwrap_or_else(|| "storage_descriptor_missing".into())),
        result = serve => result.map_err(|error| error.to_string()),
    }
}

fn descriptor_from_ack(ack: &ModuleHelloAckBody) -> Result<StorageDescriptor, String> {
    let value = ack.storage.as_ref().ok_or_else(|| {
        "storage_descriptor_missing: HELLO_ACK has no storage descriptor".to_owned()
    })?;
    serde_json::from_value(value.clone())
        .map_err(|error| format!("storage_descriptor_invalid: {error}"))
}

/// How long a fresh instance keeps retrying a lease that a predecessor still
/// holds. The lease is a kernel lock released at process exit, so a hold
/// that outlasts this budget is a second live writer, not an exit in
/// progress, and is reported as the refusal it is.
const LEASE_HELD_RETRY_BUDGET: Duration = Duration::from_secs(10);
const LEASE_HELD_RETRY_FIRST_DELAY: Duration = Duration::from_millis(50);
const LEASE_HELD_RETRY_MAX_DELAY: Duration = Duration::from_secs(1);
const SLOW_REQUEST_US: u64 = 500_000;
const VERY_SLOW_REQUEST_US: u64 = 3_000_000;
/// Most methods share the `other` latency bucket, which alone cannot tell an
/// operator which operation is busy. Track a bounded per-method table for that
/// bucket: at most `OTHER_METHOD_CAP` distinct method names get their own entry
/// and any further or unloggable names fold into `OTHER_OVERFLOW_METHOD`.
const OTHER_METHOD_CAP: usize = 64;
const OTHER_TOP_LIMIT: usize = 5;
const OTHER_OVERFLOW_METHOD: &str = "_other";

#[derive(Default)]
struct LatencyCounters {
    count: AtomicU64,
    total_us: AtomicU64,
    max_us: AtomicU64,
    over_500ms: AtomicU64,
    over_3s: AtomicU64,
}

impl LatencyCounters {
    fn record(&self, elapsed_us: u64) {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.total_us.fetch_add(elapsed_us, Ordering::Relaxed);
        self.max_us.fetch_max(elapsed_us, Ordering::Relaxed);
        if elapsed_us > SLOW_REQUEST_US {
            self.over_500ms.fetch_add(1, Ordering::Relaxed);
        }
        if elapsed_us > VERY_SLOW_REQUEST_US {
            self.over_3s.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn report(&self) -> Value {
        json!({
            "count": self.count.load(Ordering::Relaxed),
            "totalUs": self.total_us.load(Ordering::Relaxed),
            "maxUs": self.max_us.load(Ordering::Relaxed),
            "over500ms": self.over_500ms.load(Ordering::Relaxed),
            "over3s": self.over_3s.load(Ordering::Relaxed),
        })
    }
}

#[derive(Clone, Copy)]
enum RequestOperation {
    Resolve,
    ResolveProjectId,
    Enumerate,
    AgentResolve,
    Other,
}

impl RequestOperation {
    fn from_method(method: &str) -> Self {
        match method {
            "resolve" => Self::Resolve,
            "resolve_project_id" => Self::ResolveProjectId,
            "enumerate" => Self::Enumerate,
            "agent.resolve" => Self::AgentResolve,
            _ => Self::Other,
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Resolve => "resolve",
            Self::ResolveProjectId => "resolve_project_id",
            Self::Enumerate => "enumerate",
            Self::AgentResolve => "agent.resolve",
            Self::Other => "other",
        }
    }
}

#[derive(Default)]
struct RequestLatency {
    resolve: LatencyCounters,
    resolve_project_id: LatencyCounters,
    enumerate: LatencyCounters,
    agent_resolve: LatencyCounters,
    other: LatencyCounters,
    /// Per-method `(count, total_us)` for requests in the `other` bucket.
    other_methods: Mutex<BTreeMap<String, (u64, u64)>>,
}

impl RequestLatency {
    fn counters(&self, operation: RequestOperation) -> &LatencyCounters {
        match operation {
            RequestOperation::Resolve => &self.resolve,
            RequestOperation::ResolveProjectId => &self.resolve_project_id,
            RequestOperation::Enumerate => &self.enumerate,
            RequestOperation::AgentResolve => &self.agent_resolve,
            RequestOperation::Other => &self.other,
        }
    }

    fn record(&self, operation: RequestOperation, method: Option<&str>, elapsed_us: u64) {
        self.counters(operation).record(elapsed_us);
        if !matches!(operation, RequestOperation::Other) {
            return;
        }
        // `method` comes from `loggable_method`, so named entries are always
        // short plain identifiers. This std mutex is held only for integer map
        // updates, never across an await, I/O, or SQL.
        let mut methods = self
            .other_methods
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let tracked = method.filter(|name| {
            *name != OTHER_OVERFLOW_METHOD
                && (methods.contains_key(*name) || methods.len() < OTHER_METHOD_CAP)
        });
        let key = tracked.unwrap_or(OTHER_OVERFLOW_METHOD);
        let entry = methods.entry(key.to_owned()).or_insert((0, 0));
        entry.0 += 1;
        entry.1 = entry.1.saturating_add(elapsed_us);
    }

    fn other_top_report(&self) -> Value {
        // Health probes never wait on request recording: if the map is locked
        // this instant, report an empty breakdown for this probe.
        let Ok(methods) = self.other_methods.try_lock() else {
            return Value::Array(Vec::new());
        };
        let mut rows: Vec<(String, u64, u64)> = methods
            .iter()
            .filter(|(_, (count, _))| *count > 0)
            .map(|(method, (count, total_us))| (method.clone(), *count, *total_us))
            .collect();
        rows.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        Value::Array(
            rows.into_iter()
                .take(OTHER_TOP_LIMIT)
                .map(|(method, count, total_us)| {
                    json!({"method": method, "count": count, "totalUs": total_us})
                })
                .collect(),
        )
    }

    fn report(&self) -> Value {
        json!({
            "resolve": self.resolve.report(),
            "resolve_project_id": self.resolve_project_id.report(),
            "enumerate": self.enumerate.report(),
            "agent.resolve": self.agent_resolve.report(),
            "other": self.other.report(),
            "otherTop": self.other_top_report(),
        })
    }
}

#[derive(Default)]
struct HealthGauges {
    replacement: replacement_watch::Gauge,
    hub: hub_transport::Gauges,
    local_bus: Arc<bus_health::Tracker>,
    // 0: legacy backend, 1: waiting for the hub membership barrier, 2: ready.
    hub_membership: AtomicU64,
    hub_membership_incarnation: AtomicU64,
    #[cfg(test)]
    park_residence_periodic_retry: AtomicBool,
    liveness_bus_connected: AtomicBool,
    liveness_bus_authoritative: AtomicBool,
    liveness_bus_sessions: AtomicU64,
    liveness_bus_failures: AtomicU64,
    liveness_bus_parked: AtomicBool,
    bus_changes_puts: AtomicU64,
    bus_changes_failures: AtomicU64,
    bus_changes_parked: AtomicBool,
    bus_changes_connected: AtomicBool,
    fleet_epoch: fleet_epoch_current::Cache,
    placement_facts_published: AtomicU64,
    placement_facts_unpublished: AtomicU64,
    origin: store_origin::Origin,
    catalog: catalog_poll::Gauges,
    store_ready: AtomicBool,
    store_failed: AtomicBool,
    store_refusal: Arc<store_open::Refusal>,
    /// True while the open is being retried against a lease a predecessor
    /// still holds; health reports degraded rather than failing, so the
    /// daemon serves `module_warming` to callers instead of a fault.
    store_opening: AtomicBool,
    generation: AtomicI64,
    resolve_count: AtomicU64,
    enumerate_count: AtomicU64,
    journal_tail_count: AtomicU64,
    latency: RequestLatency,
    store_unavailable: AtomicU64,
    ready_after_ms: AtomicU64,
    ready_recorded: AtomicBool,
    last_operation_ms: AtomicI64,
    log_state: AtomicU64,
    hub_switch_state: AtomicU64,
    /// What hub discovery observed in this process run (`HUB_SETUP_*` constants).
    /// Stays `HUB_SETUP_INACTIVE` when `catch_up` never started, such as in
    /// standalone unit tests without a hub runtime.
    hub_setup_state: AtomicU8,
    hub_not_chosen_since: Mutex<Option<tokio::time::Instant>>,
    log_own_entries_applied: AtomicU64,
    log_mode: AtomicU64,
    log_applied: AtomicI64,
    log_head: AtomicI64,
    log_pending: AtomicI64,
    log_error: AtomicU64,
    log_error_at: AtomicI64,
    claim_refreshed: AtomicU64,
    claim_failed: AtomicU64,
    claim_conflicts: AtomicU64,
    claim_version_unknown: AtomicU64,
    claim_subject_mismatch: AtomicU64,
    claim_malformed: AtomicU64,
    self_author_conflicts: AtomicU64,
    moves_open: AtomicU64,
    move_errors: AtomicU64,
    move_inbox_rejected: AtomicU64,
    move_task_panics: AtomicU64,
    move_discovery_no_descriptions: AtomicBool,
    cut_releases_pending: AtomicU64,
    cut_releases_released: AtomicU64,
    cut_releases_stopped: AtomicU64,
    /// Session bindings this machine sent in moves out: every row written to a
    /// session-bindings stream.
    session_bindings_carried: AtomicU64,
    /// Carried bindings this machine installed as they were on the source.
    session_bindings_installed: AtomicU64,
    /// Carried bindings this machine installed as placeholders, because another
    /// binding here already held their host or runner session.
    session_bindings_placeholders: AtomicU64,
    watches_open: AtomicU64,
    watch_notices: AtomicU64,
    watch_resyncs: AtomicU64,
    #[cfg(test)]
    watch_waiting: tokio::sync::Notify,
}

impl HealthGauges {
    /// `catch_up` has not started a probe run in this process. Default (`0`).
    #[cfg(test)]
    pub(crate) const HUB_SETUP_INACTIVE: u8 = 0;
    /// `catch_up` is running and has not yet learned whether a hub is set up.
    pub(crate) const HUB_SETUP_PROBING: u8 = 1;
    /// ck-bus reported `NotSetUp`: this computer has no hub configured.
    pub(crate) const HUB_SETUP_NOT_SET_UP: u8 = 2;
    /// A hub is configured here (connected, unreachable, moving or log head read).
    pub(crate) const HUB_SETUP_CONFIGURED: u8 = 3;

    fn bus_changes_metrics(&self, mut metrics: Value) -> Value {
        metrics["livenessBusConnected"] =
            json!(if self.liveness_bus_connected.load(Ordering::Relaxed) {
                "enabled"
            } else {
                "disabled"
            });
        metrics["livenessBusAuthoritative"] =
            json!(self.liveness_bus_authoritative.load(Ordering::Relaxed));
        metrics["livenessBusSessions"] = json!(self.liveness_bus_sessions.load(Ordering::Relaxed));
        metrics["livenessBusFailures"] = json!(self.liveness_bus_failures.load(Ordering::Relaxed));
        metrics["livenessBusParkedCkbusNotExpectedBack"] =
            json!(self.liveness_bus_parked.load(Ordering::Relaxed));
        metrics["busChangesPuts"] = json!(self.bus_changes_puts.load(Ordering::Relaxed));
        metrics["busChangesFailures"] = json!(self.bus_changes_failures.load(Ordering::Relaxed));
        metrics["busChangesParkedCkbusNotExpectedBack"] =
            json!(self.bus_changes_parked.load(Ordering::Relaxed));
        metrics["busChangesConnected"] = json!(self.bus_changes_connected.load(Ordering::Relaxed));
        metrics["placementFactsPublished"] =
            json!(self.placement_facts_published.load(Ordering::Relaxed));
        metrics["placementFactsUnpublished"] =
            json!(self.placement_facts_unpublished.load(Ordering::Relaxed));
        metrics
    }

    fn cut_release_metrics(&self, mut metrics: Value) -> Value {
        metrics["cutReleasesPending"] = json!(self.cut_releases_pending.load(Ordering::Relaxed));
        metrics["cutReleasesReleased"] = json!(self.cut_releases_released.load(Ordering::Relaxed));
        metrics["cutReleasesStopped"] = json!(self.cut_releases_stopped.load(Ordering::Relaxed));
        metrics
    }
}

/// Volatile liveness state read from prefrontal's session-liveness bucket. Never
/// journaled (I8 forbids liveness in the topology journal); it exists to
/// annotate enumerate answers, to answer `agent.session_liveness`, and to feed
/// future GC-candidacy signals, so a wrong, late, or absent feed can never
/// corrupt topology.
#[derive(Default)]
struct LivenessState {
    bus: liveness_bus::Mirror,
}

/// A host session as the liveness bucket names it. The two parts are kept
/// apart and never concatenated: the same session id under two harnesses is
/// two sessions.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct SessionKey {
    harness: String,
    session_id: String,
}

impl SessionKey {
    fn new(harness: &str, session_id: &str) -> Self {
        Self {
            harness: harness.into(),
            session_id: session_id.into(),
        }
    }
}

struct ProjectsHandler {
    permission_recovery: Arc<dyn hub_reconcile::callosum::PermissionRecoveryClient>,
    recovery_writer: Arc<tokio::sync::Mutex<()>>,
    store: Arc<Mutex<Option<RegistryStore>>>,
    hello_refusal: Arc<HelloRefusal>,
    health: Arc<HealthGauges>,
    liveness: Arc<Mutex<LivenessState>>,
    /// What the daemon stamped on each route when it was bound. The daemon
    /// stamps it once, at `route.bind`, never per request, so it is recorded
    /// here and looked up for every request on that route.
    route_admissions: Arc<Mutex<HashMap<RouteKey, RouteAdmission>>>,
    /// Volatile reply token: never persisted in the request-key cache.
    incarnation: String,
    clock: fn() -> i64,
    request_clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    module_started_at: Instant,
    consent_coordinator: consent::ConsentCoordinator,
    consent_connector: Arc<dyn consent_client::ConsentConnector>,
    fleet_keybook: Arc<dyn hub_membership::peers::FleetKeybook>,
    agent_requests: agent_requests::Setting,
    commits: Arc<tokio::sync::Notify>,
    mail: mail_assignments::Mail,
    folder_presence_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    callosum_identity: Arc<dyn hub_membership::peers::IdentityRead>,
    hub_move_peer_labels: Arc<dyn hub_move::ComputerLabels>,
    member_name_sync_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    project_folders: Arc<project_folder::Folders>,
    bus_changes_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    liveness_bus_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    grant_revoke_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    grant_revoke_drain: Arc<grant_revokes::FirstDrain>,
    device_removed_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    device_removed_wake: Arc<tokio::sync::Notify>,
    replacement_watch: replacement_watch::Worker,
    permission_revoke_sql: Arc<move_driver::SqlOperations>,
    bus_changes_sql: Arc<move_driver::SqlOperations>,
    feed_waits: tokio::sync::Semaphore,
    feed_clock: Arc<dyn agent_reads::FeedClock>,
    watches: Arc<watches::Watches>,
    role_leases: Arc<role_leases::Leases>,
    /// Unit tests shorten this policy; production uses the ten-second default.
    lease_retry_budget: Duration,
    writer: Arc<tokio::sync::Mutex<()>>,
    draining: tokio::sync::watch::Sender<bool>,
    catch_up_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    hub_residence: Arc<Mutex<Option<hub_residence::Running>>>,
    hub_sql: Arc<move_driver::SqlOperations>,
    hub_tail_task: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
    hub_shared_log: Arc<Mutex<Option<Arc<dyn hub_identity_log::SharedLog>>>>,
    restore_run_client: Arc<dyn restore_ops::RestoreRunClient>,
    hub_switch: Option<hub_switch::Switch>,
    catch_up_wake: Arc<tokio::sync::Notify>,
    participant_discovery: Arc<dyn participant_discovery::ParticipantDiscovery>,
    catalog_agent: catalog_agent::CatalogAgent,
    install_review_commit: Arc<tokio::sync::Mutex<()>>,
    catalog_use_writer: tokio::sync::Mutex<()>,
    /// The install review v2 cutover switch; see
    /// `catalog_install_target::review_v2::LEGACY_REVIEW_RETIRED`.
    legacy_review_retired: bool,
    #[cfg(test)]
    install_platform_override: Option<&'static str>,
    #[cfg(test)]
    install_update_reply_limit: Option<usize>,
    #[cfg(test)]
    install_review_commit_probe: Option<Arc<catalog_install_target::ReviewCommitProbe>>,
    catalog_publish: catalog_publish::Publisher,
    catalog_seeder: catalog_seed::Seeder,
    /// Serializes this machine's state-changing session-bindings requests, so a
    /// request left running by a cancelled caller cannot interleave with its
    /// retry.
    session_move_lock: Arc<tokio::sync::Mutex<()>>,
    catalog_poll_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    catalog_browse_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    catalog_browse: Arc<catalog_browse::BrowseRefresh>,
    catalog_poll_wake: Arc<tokio::sync::Notify>,
    catalog_update_checks: Arc<catalog_poll::UpdateChecks>,
    /// Counts the catalog's blocking jobs that hold a store handle: the poll
    /// worker's SQL (including kind-default reconciliation) and the startup jobs.
    catalog_sql: Arc<move_driver::SqlOperations>,
    root_maintenance_sql: Arc<move_driver::SqlOperations>,
    root_upgrades: root_maintenance::Upgrades,
    head_handover_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    door_client: door_client::DoorClient,
    move_wake: Arc<move_driver::MoveWake>,
    move_driver_task: Mutex<Option<move_driver::MoveDriver>>,
    /// The queue of session end stamps from observed bucket deletes, and the task
    /// that writes them and prunes long-ended bindings.
    session_upkeep: Arc<session_upkeep::SessionUpkeep>,
    session_upkeep_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// Counts the upkeep task's blocking jobs that hold a store handle.
    session_upkeep_sql: Arc<move_driver::SqlOperations>,
    agent_id_draw: fn() -> Result<String, HandlerError>,
    agent_avatar_draw: fn() -> Result<entorhinal_core::agent::StoredAgentAvatar, HandlerError>,
    /// Names the module providing each session capability on first use of a
    /// route, and once more before refusing a cached mismatch or unbound answer.
    provider_resolver: Arc<dyn sessions::ProviderResolver>,
    pack_preview_transport: Arc<dyn project_pack::PreviewTransport>,
    pub(crate) folder_follow: Arc<dyn relocate_root::coordinator::FolderFollowTransport>,
    operator_confirmer: Arc<dyn agent_ops::OperatorConfirmer>,
    folder_access_probe: shared_write::FolderAccessProbe,
    confirmation_slot: Arc<Mutex<Option<agent_ops::ConfirmationSlot>>>,
    phone_creation_keys: record_creation::PhoneCreationKeys,
    #[cfg(test)]
    confirmation_admission_barrier: Option<Arc<tokio::sync::Barrier>>,
    #[cfg(test)]
    shared_commit_hook: Option<Arc<dyn Fn() + Send + Sync>>,
    /// The module's own `Arc` of this handler, held weakly, so a served read
    /// can hand an owned handler to the blocking pool. `into_served` installs
    /// it; only handlers that unit tests build by value lack it.
    this: std::sync::OnceLock<std::sync::Weak<ProjectsHandler>>,
    /// Counts served reads running on the blocking pool, including ones whose
    /// caller was refused at the deadline: draining waits for them.
    served_reads: Arc<move_driver::SqlOperations>,
}

/// The parts of a route's bind stamp that decide what the route may do here.
#[derive(Clone, Debug, Default)]
struct RouteAdmission {
    principal: Option<Principal>,
    #[cfg(test)]
    bind_harness: Option<String>,
    providers: Arc<sessions::RouteProviders>,
    disconnected: tokio_util::sync::CancellationToken,
    /// The daemon's authority stamp, never a caller-supplied tool argument.
    scope: Option<ScopeStamp>,
    /// The daemon's verified operator-app stamp from `route.bind`, never caller input.
    operator_app: Option<subc_protocol::peer::OperatorApp>,
    /// The daemon's verified caller process attestation from `route.bind`.
    caller_attestation: Option<subc_protocol::peer::CallerAttestation>,
    call_mode: Option<subc_protocol::call_mode::CallMode>,
    /// The flow whose scope the route was opened under, if any.
    flow_id: Option<String>,
    /// Retain the SDK's connection identity until this admission is removed.
    handle: Option<RouteHandle>,
}

impl RouteAdmission {
    fn from_bind(principal: Option<Principal>, scope: Option<&ScopeStamp>) -> Self {
        Self {
            principal,
            #[cfg(test)]
            bind_harness: None,
            providers: Arc::default(),
            disconnected: tokio_util::sync::CancellationToken::new(),
            scope: scope.cloned(),
            operator_app: None,
            caller_attestation: None,
            call_mode: None,
            flow_id: scope.and_then(|stamp| stamp.attributes.flow_id.clone()),
            handle: None,
        }
    }

    fn federated_facts(&self) -> Option<&FederatedAttributes> {
        self.scope.as_ref()?.attributes.federated.as_ref()
    }

    fn paired_peer(&self) -> Option<&FederatedAttributes> {
        // The daemon attests the federated scope; the bind harness is not authority.
        if matches!(&self.principal, Some(Principal::Reserved { module_id }) if module_id == "callosum")
        {
            self.federated_facts()
        } else {
            None
        }
    }

    /// Local-only operations require no scope, not merely an absent claim.
    fn is_unscoped_local(&self) -> bool {
        self.scope.is_none() && self.flow_id.is_none()
    }

    /// The daemon's verified local operator-app stamp on an unscoped direct route.
    fn operator_app(&self) -> Option<&subc_protocol::peer::OperatorApp> {
        if self.is_unscoped_local() && matches!(self.principal, Some(Principal::Direct)) {
            self.operator_app.as_ref()
        } else {
            None
        }
    }

    /// The daemon's verified `(incarnation, spawn)` for this bound module route.
    fn caller_process(&self) -> Option<(&str, u64)> {
        self.caller_attestation
            .as_ref()
            .map(|caller| (caller.incarnation.as_str(), caller.spawn))
    }

    /// An ordinary scope remains scoped. A federated device stamp alone gives
    /// pairing facts, not an agent or flow claim.
    fn claim_scope(&self) -> Option<&ScopeStamp> {
        self.scope.as_ref().filter(|scope| {
            scope.kind != ScopeKind::Federated
                || scope
                    .attributes
                    .federated
                    .as_ref()
                    .is_none_or(|facts| facts.remote_claim.is_some())
        })
    }

    fn admit_peer_hub_move(&self, method: Option<&str>) -> Result<(), HandlerError> {
        if self
            .paired_peer()
            .is_some_and(|peer| peer.peer_class == FederatedPeerClass::Computer)
            && method != Some(hub_move::STATUS)
        {
            return Err(HandlerError::new(
                "caller_forbidden",
                "paired computers may only read hub move status",
            ));
        }
        Ok(())
    }
}

type RouteKey = (u16, u32);

fn route_key(handle: &RouteHandle) -> RouteKey {
    (handle.channel, handle.epoch)
}

/// The one module besides the operator that may change the registry: the
/// executive registers repositories and writes the
/// user's decisions.
const WRITER_MODULE: &str = "prefrontal";

/// Methods that change the registry or the liveness state derived from it.
/// The daemon's channel-0 registry read for its settings gate; the reply is
/// `enumerate {}`'s result. See `ProjectsHandler::control_enumerate`.
const PROJECTS_ENUMERATE_CONTROL_OP: &str = "projects.enumerate";
/// Lightweight settings-gate poll for the daemon: only the journal head and
/// process incarnation, with no enumeration or root disk stats.
/// See `ProjectsHandler::control_generation`.
const PROJECTS_GENERATION_CONTROL_OP: &str = "projects.generation";
/// Well inside the daemon's 10 s timeout for `projects.enumerate` and
/// `projects.generation`.
const CONTROL_ENUMERATE_DEADLINE: Duration = Duration::from_secs(5);

const MUTATING_METHODS: &[&str] = &[
    mail_assignments::PREPARE,
    mail_assignments::COMMIT,
    mail_assignments::ACK,
    restore_ops::TAKE_ALL,
    project_folder::ADD,
    project_folder::CANCEL,
    "placement.backfill",
    user_profile::SET,
    store_origin::ADOPT,
    "project.set_domain",
    project_kind::SEED,
    project_pack::SET,
    project_pack::CLEAR,
    project_pack::SET_DEFAULT,
    project_pack::SEED,
    "agent.repair_workspaces",
    "agent.apply_avatar_manifest",
    "register",
    register_many::METHOD,
    record_creation::WORKSPACE,
    relocate_root::METHOD,
    "assign_workspace",
    "set_workspace_root",
    workspace_approval::APPROVE,
    workspace_approval::APPROVE_CONFIRMED,
    workspace_approval::UNAPPROVE,
    "set_owned_remotes",
    "upgrade_implicit",
    project_remove::PROJECT,
    project_remove::WORKSPACE,
    project_remove::MERGE,
    "seed_import",
    "rebuild",
    "add_root",
    "refresh_root_key",
    "rebind_root",
    "attach_root",
    "identity_log.enable",
    catalog_ops::ADD,
    catalog_ops::REPIN,
    catalog_ops::REMOVE,
    catalog_hire::METHOD,
    catalog_publish::PUBLISH,
    catalog_publish::PUBLISH_RELEASE,
    catalog_publish::WITHDRAW,
    catalog_publish::UNWITHDRAW,
    catalog_seed::SEED,
    catalog_agent::ACK_ACTIVATION,
    catalog_install_target::SET,
    catalog_install_target::review_v2::APPLY,
    catalog_install_target::review_v2::APPLY_CHECKED,
    catalog_auto_updates::SET,
    catalog_install_target::remove::REMOVE,
    "remove_root",
    "move_root_to_new_project",
    "attach_derived_parent",
    "approve_root",
    "approve_root_confirmed",
    "unapprove_root",
    "approve_project",
    "approve_projects",
    "unapprove_project",
    "agent.create",
    "agent.rename",
    "agent.update_tag",
    "agent.set_labels",
    "agent.set_avatar",
    "agent.set_github_identity",
    "agent.set_supervisor",
    "agent.dispose",
    "agent.dispose_many",
    "agent.merge",
    "agent.import",
    "agent.register_session",
    sessions::END_SESSION,
    sessions::SET_SESSION_NETWORK,
    sessions::SET_DATA_REFS,
    "agent.refresh_claims",
    hub_residence::TAKE,
    "member.set_name",
    "role.take",
    role_leases::ACK,
    role_leases::RELEASE,
    role_leases::YIELD,
    "agent.move",
    archive_ops::ARCHIVE,
    archive_ops::RESTORE,
    archive_ops::ARCHIVE_CANCEL,
    archive_ops::RESTORE_CANCEL,
    "agent.move_abort",
    "agent.set_lid_close_moves",
    hub_move::ADMIT,
    hub_move::CANCEL,
    hub_move::COMMITTED,
    hub_join::APPLY,
    hub_reconcile::APPLY,
    hub_recovery::PUBLISH,
    hub_join::CANCEL,
    hub_leave::PREPARE,
    hub_leave::FINALIZE,
    hub_leave::ABORT,
    permissions::REVOKE,
    catalog_use::SET,
    catalog_use::CLEAR,
    catalog_use::SYNC,
];

const FOLDER_CONFIRM_OPERATIONS: &[&str] = &[
    "approve_root",
    "approve_project",
    "approve_projects",
    "register",
    register_many::METHOD,
    "attach_root",
    "add_root",
    workspace_approval::APPROVE,
];

const ALWAYS_PROMPT_FOLDER_WRITES: &[&str] = &[
    "approve_root_confirmed",
    workspace_approval::APPROVE_CONFIRMED,
    relocate_root::METHOD,
];

const ROUTINE_CONFIRM_OPERATIONS: &[&str] = &[
    project_folder::ADD,
    project_folder::CANCEL,
    "agent.create",
    "agent.rename",
    "agent.update_tag",
    "agent.set_labels",
    "agent.set_avatar",
    user_profile::SET,
];

fn is_confirmed_folder_write(method: &str) -> bool {
    FOLDER_CONFIRM_OPERATIONS.contains(&method) || ALWAYS_PROMPT_FOLDER_WRITES.contains(&method)
}

fn requires_folder_confirmation(method: &str, params: &Value) -> bool {
    is_confirmed_folder_write(method)
        || (method == "set_workspace_root"
            && params.get("root").is_some_and(|root| !root.is_null()))
}

/// Admit most project and workspace mutations from the operator (`Direct`)
/// or executive, but unconfirmed identity mutations normally only from the
/// executive relay. The Credential Vault can also set a GitHub App binding.
/// The async serving path separately confirms eligible Direct identity writes.
/// Workspace correction is Direct-only and never executive.
/// Enabling the shared log is an operator decision, never an executive write.
///
/// This stops a module that has no business writing here from changing the
/// registry by accident or through a bug. Project ids key other modules' state,
/// so a stray `remove` would cut a project off from it. It is not a security
/// boundary: any process running as the user can connect as `Direct` or open
/// the store file itself. A route with no recorded principal is refused rather
/// than assumed to be the operator.
fn authorize_write(method: &str, principal: Option<&Principal>) -> Result<(), HandlerError> {
    if method == record_creation::WORKSPACE {
        return Err(HandlerError::new(
            "write_not_permitted",
            "creating a workspace requires the served confirmation path",
        ));
    }
    if method == catalog_hire::METHOD {
        return match principal {
            Some(Principal::Reserved { module_id }) if module_id == "prefrontal" => Ok(()),
            _ => Err(HandlerError::new(
                "caller_forbidden",
                "catalog hire requires reserved:prefrontal",
            )),
        };
    }
    if method == user_profile::SET {
        user_profile::admit(principal, None)?;
        return if matches!(principal, Some(Principal::Direct)) {
            Err(HandlerError::new(
                "operator_presence_unavailable",
                "Direct user.set requires the served operator confirmation path",
            ))
        } else {
            Ok(())
        };
    }
    if SELF_ADMITTED_METHODS.contains(&method) {
        return Ok(());
    }
    let operator_confirmed = is_confirmed_folder_write(method)
        || project_pack::CONFIRMED.contains(&method)
        || matches!(method, project_folder::ADD | project_folder::CANCEL);
    if operator_confirmed && matches!(principal, Some(Principal::Direct)) {
        return Err(HandlerError::new(
            "operator_presence_unavailable",
            format!("Direct {method} requires the served operator confirmation path"),
        ));
    }
    if method == store_origin::ADOPT
        || method == restore_ops::TAKE_ALL
        || method == "placement.backfill"
        || method == "move_root_to_new_project"
        || method == "identity_log.enable"
        || hub_move::WRITES.contains(&method)
        || hub_join::WRITES.contains(&method)
        || hub_reconcile::WRITES.contains(&method)
        || catalog_ops::WRITES.contains(&method)
        || matches!(
            method,
            catalog_publish::PUBLISH
                | catalog_publish::PREVIEW_RELEASE
                | catalog_publish::PUBLISH_RELEASE
        )
        || catalog_publish::STATUS_WRITES.contains(&method)
        || method == catalog_seed::SEED
        || matches!(method, project_pack::PREVIEW_SEED | project_pack::SEED)
    {
        return match principal {
            Some(Principal::Direct) => Ok(()),
            other => Err(HandlerError::new(
                "write_not_permitted",
                format!("'{method}' is accepted only from the operator (ck); this route was opened by {}", principal_label(other)),
            )),
        };
    }
    if operator_confirmed
        || matches!(
            method,
            "unapprove_root"
                | "unapprove_project"
                | "set_workspace_root"
                | workspace_approval::UNAPPROVE
        )
    {
        return if matches!(principal, Some(Principal::Direct)) {
            Ok(())
        } else {
            Err(HandlerError::new(
                "write_not_permitted",
                format!("'{method}' is accepted only from the operator (ck); this route was opened by {}", principal_label(principal)),
            ))
        };
    }
    if agent_ops::MUTATING_METHODS.contains(&method) {
        if method == "agent.repair_workspaces" && !matches!(principal, Some(Principal::Direct)) {
            return Err(HandlerError::new(
                "direct_caller_required",
                "agent.repair_workspaces requires the operator (ck), with confirmation",
            ));
        }
        if matches!(method, "agent.apply_avatar_manifest" | "agent.dispose_many")
            && !matches!(principal, Some(Principal::Direct))
        {
            return Err(HandlerError::new(
                "direct_caller_required",
                format!("{method} requires the operator (ck), with confirmation"),
            ));
        }
        let github = method == agent_ops::SET_GITHUB_IDENTITY;
        return match principal {
            Some(Principal::Reserved { module_id })
                if module_id == WRITER_MODULE || (github && module_id == "claustrum") => Ok(()),
            Some(Principal::Direct) => Err(HandlerError::new(
                "direct_identity_write_not_admitted",
                format!("'{method}' must be called through {WRITER_MODULE}'s relay; Direct Fonso identity writes are not admitted"),
            )),
            other => {
                let vault = if github { " or reserved:claustrum" } else { "" };
                Err(HandlerError::new(
                    "write_not_permitted",
                    format!("'{method}' changes Fonso identity and is accepted only from reserved:{WRITER_MODULE}{vault}; this route was opened by {}", principal_label(other)),
                ))
            }
        };
    }
    if !MUTATING_METHODS.contains(&method) {
        return Ok(());
    }
    match principal {
        Some(Principal::Direct) => Ok(()),
        Some(Principal::Reserved { module_id }) if module_id == WRITER_MODULE => Ok(()),
        other => Err(HandlerError {
            code: "write_not_permitted".to_string(),
            detail: None,
            message: format!(
                "'{method}' changes the registry and is accepted only from the operator (ck) or {WRITER_MODULE}; this route was opened by {}",
                principal_label(other)
            ),
        }),
    }
}

/// Refuse a mutating method on a route opened under a flow's scope, whoever
/// opened it.
///
/// A flow acts as its owner agent, and the executive can open a route under a
/// flow's scope, so that route carries the executive's principal. Admitting it
/// on the principal alone would let a flow change the registry with authority
/// granted only to the operator and the executive. No flow needs to write
/// here, so every mutation on a flow-scoped route refuses. Reads stay open
/// because they answer every caller alike.
fn refuse_flow_write(method: &str, flow_id: Option<&str>) -> Result<(), HandlerError> {
    match flow_id {
        Some(flow_id) if MUTATING_METHODS.contains(&method) => Err(HandlerError {
            code: "flow_scope_not_admitted".to_string(),
            detail: None,
            message: format!(
                "'{method}' changes the registry and is not accepted on a route opened under flow '{flow_id}'"
            ),
        }),
        _ => Ok(()),
    }
}

fn principal_label(principal: Option<&Principal>) -> String {
    match principal {
        Some(Principal::Direct) => "direct".to_string(),
        Some(Principal::Reserved { module_id }) => format!("reserved:{module_id}"),
        Some(Principal::Unverified) => "unverified".to_string(),
        None => "an unknown route".to_string(),
    }
}

impl ProjectsHandler {
    fn startup_refusal(&self) -> Option<String> {
        self.hello_refusal
            .error
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    #[cfg(test)]
    fn new() -> Result<Self, std::io::Error> {
        Self::new_with_start(Instant::now())
    }

    fn new_with_start(module_started_at: Instant) -> Result<Self, std::io::Error> {
        let incarnation = incarnation::new_incarnation().map_err(|error| {
            std::io::Error::other(format!("cannot mint process incarnation: {error}"))
        })?;
        Ok(Self::with_runtime_started(
            incarnation,
            unix_millis,
            module_started_at,
        ))
    }

    #[cfg(test)]
    fn with_runtime(incarnation: String, clock: fn() -> i64) -> Self {
        Self::with_runtime_started(incarnation, clock, Instant::now())
    }

    fn with_runtime_started(
        incarnation: String,
        clock: fn() -> i64,
        module_started_at: Instant,
    ) -> Self {
        let route_admissions = Arc::new(Mutex::new(HashMap::new()));
        let operator_confirmer =
            Arc::new(agent_ops::DaemonConfirmer::new(route_admissions.clone()));
        let move_wake = Arc::new(move_driver::MoveWake::default());
        let clock_origin = module_started_at;
        let request_clock =
            Arc::new(move || clock_origin.elapsed().as_micros().min(u64::MAX as u128) as u64);
        let store = Arc::new(Mutex::new(None));
        let client = Arc::new(log_client::SubcConnector::from_args(
            std::env::args_os().skip(1),
        ));
        let participant_discovery = Arc::new(participant_discovery::SubcParticipantDiscovery::new(
            client.clone(),
        ));
        let health = Arc::new(HealthGauges::default());
        let hub_switch = (!cfg!(test)).then(|| {
            hub_switch::Switch::new(hub_transport::Hub::new(
                log_client::SubcConnector::from_args(std::env::args_os().skip(1)),
                health.clone(),
            ))
        });
        let permission_connector = Arc::new(log_client::SubcConnector::from_args(
            std::env::args_os().skip(1),
        ));
        let catalog_sql: Arc<move_driver::SqlOperations> = Arc::default();
        let catalog_browse = Arc::new(catalog_browse::BrowseRefresh::new(
            Arc::downgrade(&store),
            catalog_sql.clone(),
            clock,
        ));
        Self {
            store,
            permission_recovery: hub_reconcile::callosum::default_client(
                permission_connector.clone(),
            ),
            recovery_writer: Arc::default(),
            hello_refusal: Arc::new(HelloRefusal::default()),
            health,
            liveness: Arc::new(Mutex::new(LivenessState::default())),
            route_admissions,
            incarnation,
            clock,
            request_clock,
            module_started_at,
            consent_coordinator: consent::ConsentCoordinator::default(),
            agent_requests: agent_requests::Setting::default(),
            consent_connector: Arc::new(consent_client::SubcCingulate {
                connector: permission_connector.clone(),
            }),
            callosum_identity: Arc::new(hub_membership::peers::CallosumIdentity(
                permission_connector.clone(),
            )),
            hub_move_peer_labels: Arc::new(hub_move::CallosumLabels(permission_connector.clone())),
            member_name_sync_task: Mutex::new(None),
            fleet_keybook: Arc::new(hub_membership::peers::CallosumKeybook(
                permission_connector.clone(),
            )),
            replacement_watch: replacement_watch::Worker::new(permission_connector),
            commits: Arc::new(tokio::sync::Notify::new()),
            mail: mail_assignments::Mail::default(),
            bus_changes_task: Mutex::new(None),
            folder_presence_task: Mutex::new(None),
            project_folders: Arc::default(),
            liveness_bus_task: Mutex::new(None),
            grant_revoke_task: Mutex::new(None),
            grant_revoke_drain: Arc::default(),
            device_removed_task: Mutex::new(None),
            device_removed_wake: Arc::default(),
            permission_revoke_sql: Arc::default(),
            bus_changes_sql: Arc::default(),
            feed_waits: tokio::sync::Semaphore::new(8),
            feed_clock: Arc::new(agent_reads::TokioFeedClock),
            watches: Arc::default(),
            role_leases: Arc::default(),
            lease_retry_budget: LEASE_HELD_RETRY_BUDGET,
            writer: Arc::new(tokio::sync::Mutex::new(())),
            draining: tokio::sync::watch::channel(false).0,
            catch_up_task: Mutex::new(None),
            hub_residence: Arc::default(),
            hub_sql: Arc::default(),
            hub_tail_task: Arc::default(),
            hub_shared_log: Arc::default(),
            #[cfg(not(test))]
            restore_run_client: Arc::new(restore_ops::SubcRestoreRunClient::new(client.clone())),
            #[cfg(test)]
            restore_run_client: Arc::new(restore_ops::UnavailableRestoreRunClient),
            hub_switch,
            catch_up_wake: Arc::default(),
            participant_discovery,
            catalog_agent: catalog_agent::CatalogAgent::default(),
            install_review_commit: Arc::default(),
            catalog_use_writer: Default::default(),
            legacy_review_retired: catalog_install_target::review_v2::LEGACY_REVIEW_RETIRED,
            #[cfg(test)]
            install_platform_override: None,
            #[cfg(test)]
            install_update_reply_limit: None,
            #[cfg(test)]
            install_review_commit_probe: None,
            catalog_publish: catalog_publish::Publisher::default(),
            catalog_seeder: catalog_seed::Seeder::default(),
            session_move_lock: Arc::new(tokio::sync::Mutex::new(())),
            catalog_poll_task: Mutex::new(None),
            catalog_browse_task: Mutex::new(None),
            catalog_browse,
            catalog_poll_wake: Arc::default(),
            catalog_update_checks: Arc::default(),
            catalog_sql,
            root_maintenance_sql: Arc::default(),
            root_upgrades: Default::default(),
            head_handover_task: Mutex::new(None),
            door_client: door_client::DoorClient::production(log_client::SubcConnector::from_args(
                std::env::args_os().skip(1),
            )),
            move_wake,
            move_driver_task: Mutex::new(None),
            session_upkeep: Arc::default(),
            session_upkeep_task: Mutex::new(None),
            session_upkeep_sql: Arc::default(),
            agent_id_draw: shared_write::draw_agent_id,
            agent_avatar_draw: shared_write::draw_agent_avatar,
            #[cfg(not(test))]
            provider_resolver: Arc::new(sessions::SubcProviderResolver::from_args(
                std::env::args_os().skip(1),
            )),
            // Fixtures opt into a provider when they exercise a capability.
            #[cfg(test)]
            provider_resolver: Arc::new(fake_daemon::FakeDaemon::new(
                fake_daemon::DaemonSnapshot::new(0, vec![], vec![]),
            )),
            pack_preview_transport: client.clone(),
            folder_follow: client,
            operator_confirmer,
            folder_access_probe: Arc::new(shared_write::probe_directory),
            confirmation_slot: Arc::new(Mutex::new(None)),
            phone_creation_keys: record_creation::PhoneCreationKeys::default(),
            #[cfg(test)]
            confirmation_admission_barrier: None,
            #[cfg(test)]
            shared_commit_hook: None,
            this: std::sync::OnceLock::new(),
            served_reads: Arc::default(),
        }
    }

    fn route_admissions(&self) -> std::sync::MutexGuard<'_, HashMap<RouteKey, RouteAdmission>> {
        self.route_admissions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// An unknown route gets the empty admission: no principal, which
    /// `authorize_write` refuses rather than treating as the operator.
    fn admission_for(&self, key: RouteKey) -> RouteAdmission {
        self.route_admissions()
            .get(&key)
            .cloned()
            .unwrap_or_default()
    }

    /// Whether a request on this route may run `method`. A flow-scoped route may
    /// not write at all. Project writes are admitted from `Direct` (the `ck`
    /// command-line clients) or the executive. Agent identity writes are admitted
    /// here from the executive (`reserved:prefrontal`), except that the Credential
    /// Vault (`reserved:claustrum`) may also set a GitHub App binding. Every
    /// local process, including an agent's shell, reaches entorhinal as `Direct`.
    /// The one way a `Direct` caller writes agent identity is `write_wait`,
    /// which asks the operator to approve confirmable methods at a presence
    /// prompt first. Nothing else skips this refusal.
    /// Enabling the identity log is reserved to an unscoped operator route.
    /// `agent.register_session` is admitted only from the module the daemon
    /// names as the sole provider of a session capability. Only the asynchronous
    /// `handle_served_request` path may resolve or use the route's capability
    /// cache; the synchronous request handler always refuses without resolving.
    fn admit(&self, method: &str, key: RouteKey) -> Result<RouteAdmission, HandlerError> {
        self.admit_with(method, key, None)
            .map(|(admission, _)| admission)
    }

    /// `admit`, plus the capability rules for session registration and writes
    /// against the route's claimant resolution supplied by the served path.
    /// Returns the registration role, and `None` for every other method.
    fn admit_with(
        &self,
        method: &str,
        key: RouteKey,
        providers: Option<&sessions::ResolvedProviders>,
    ) -> Result<(RouteAdmission, Option<sessions::SessionRole>), HandlerError> {
        self.admit_store_method(method)?;
        let admission = self.admission_for(key);
        admission.admit_peer_hub_move(Some(method))?;
        if method == mail_assignments::WATCH {
            self.admit_store_write()?;
            mail_assignments::admit_operator(&admission)?;
            return Ok((admission, None));
        }
        if matches!(method, hub_reconcile::REPORT | hub_reconcile::APPLY) {
            hub_reconcile::admit(&admission)?;
        }
        if hub_leave::METHODS.contains(&method)
            || method == hub_move::COMMITTED
            || hub_recovery::METHODS.contains(&method)
        {
            hub_leave::admit(&admission)?;
            return Ok((admission, None));
        }
        if matches!(
            method,
            project_folder::ADD
                | project_folder::JOB
                | project_folder::WATCH
                | project_folder::CANCEL
        ) {
            project_folder::admit(&admission)?;
        }
        if matches!(method, user_profile::GET | user_profile::SET) {
            user_profile::admit(admission.principal.as_ref(), admission.flow_id.as_deref())?;
        }
        if method == catalog_browse::AVAILABLE {
            catalog_browse::admit(admission.principal.as_ref(), admission.flow_id.as_deref())?;
        }
        if method == catalog_card_status::METHOD {
            catalog_card_status::admit(admission.principal.as_ref())?;
        }
        if method == catalog_install_target::UPDATE_PREVIEW {
            catalog_install_target::admit_preview(&admission)?;
        }
        if project_remove::write(method) {
            project_remove::admit_write(method, &admission)?;
            return Err(HandlerError::new(
                "operator_presence_unavailable",
                "removal requires the served operator confirmation path",
            ));
        }
        if method == project_remove::REMOVALS {
            project_remove::admit_removals(&admission)?;
        }
        if method == project_remove::REMOVED {
            project_remove::admit_removed(&admission)?;
        }
        if method == agents_ever_here::METHOD {
            agents_ever_here::admit(&admission)?;
        }
        if matches!(method, project_remove::RECEIPT | project_remove::RECEIPTS) {
            project_remove::admit_receipts(&admission)?;
        }
        permissions::admit(method, admission.principal.as_ref())?;
        if method == catalog_publish::PREVIEW_RELEASE && admission.flow_id.is_some() {
            return Err(HandlerError::new(
                "flow_scope_not_admitted",
                "catalog.preview_release is not accepted on a flow-scoped route",
            ));
        }
        refuse_flow_write(method, admission.flow_id.as_deref())?;
        if paired_app::is_write(method) && admission.paired_app_device().is_some() {
            return Err(HandlerError::new(
                "operator_presence_unavailable",
                format!("paired desktop {method} requires the served operator confirmation path"),
            ));
        }
        if method == catalog_install_target::SET {
            catalog_install_target::admit_target_write(&admission)?;
        } else if matches!(
            method,
            catalog_publish::PREVIEW_RELEASE
                | catalog_publish::PUBLISH_RELEASE
                | catalog_publish::PUBLISHABLE_SCOPES
                | catalog_poll::CHECK_UPDATES
        ) {
            catalog_publish::admit_release(method, &admission)?;
        } else {
            let hub_move_write = hub_move::WRITES.contains(&method);
            if hub_move_write
                && admission
                    .scope
                    .as_ref()
                    .is_some_and(|scope| scope.kind == ScopeKind::Federated)
            {
                return Err(HandlerError::new(
                    "write_not_permitted",
                    "hub move writes are not accepted on federated routes",
                ));
            }
            let principal = admission.principal.as_ref();
            let local_callosum_move = hub_move_write
                && matches!(principal, Some(Principal::Reserved { module_id }) if module_id == "callosum")
                && admission.is_unscoped_local();
            if !local_callosum_move {
                authorize_write(method, principal)?;
            }
            admission.admit_unpaired_assignment(method)?;
        }
        if self
            .health
            .hub
            .movement
            .join_applying
            .load(Ordering::Acquire)
            && MUTATING_METHODS.contains(&method)
            && !hub_join::WRITES.contains(&method)
        {
            if method == hub_move::ADMIT {
                self.require_no_hub_leave()?;
            }
            return Err(if method == move_admission::MOVE {
                hub_move::moving()
            } else {
                HandlerError::new("hub_not_ready", "joining another hub")
            });
        }
        if method == member::SET_NAME {
            member::admit(admission.principal.as_ref())?;
        }
        if method == retired_chats::METHOD {
            retired_chats::admit(admission.principal.as_ref())?;
        }
        if method == hub_membership::METHOD {
            hub_membership::admit(&admission)?;
        }
        if matches!(
            method,
            restore_ops::HERE | restore_ops::TAKE_CHECK | restore_ops::TAKE_ALL
        ) {
            restore_ops::admit_here(&admission)?;
        }
        if method == roles::TAKE {
            self.admit_role_take(key)?;
        }
        if method == hub_residence::TAKE {
            self.admit_residence_take(key)?;
        }
        if method == claims::REFRESH {
            self.admit_claim_refresh(key)?;
        }
        if [
            sessions::END_SESSION,
            sessions::SET_SESSION_NETWORK,
            sessions::SET_DATA_REFS,
        ]
        .contains(&method)
        {
            sessions::admit_orchestrator_write(method, providers, admission.principal.as_ref())?;
        }
        let role = if method == sessions::REGISTER_SESSION {
            Some(sessions::admit_session_registration(
                providers,
                admission.principal.as_ref(),
            )?)
        } else {
            None
        };
        Ok((admission, role))
    }

    fn with_store<T>(
        &self,
        operation: impl FnOnce(&RegistryStore) -> Result<T, RegistryError>,
    ) -> Result<T, HandlerError> {
        let store = self.health.store_refusal.lookup(&self.store, || {
            HandlerError::new("storage_unavailable", "projects storage is not ready")
        })?;
        // The slot protects installation only. SQLite's writer connection lock
        // still serializes whole mutation transactions; reads have a separate
        // connection and must not queue behind a writer holding that lock.
        operation(&store).map_err(|error| match &error {
            _ if error.is_damaged() => store_damage::refusal(),
            RegistryError::Domain {
                code,
                detail: Some(_),
                ..
            } if matches!(
                code.as_str(),
                "root_identity_unverifiable" | "join_archived_agents_present"
            ) =>
            {
                error.into()
            }
            _ => HandlerError {
                code: match &error {
                    RegistryError::Domain { code, .. } => code.clone(),
                    _ => "storage_error".to_string(),
                },
                message: error.to_string(),
                detail: None,
            },
        })
    }

    fn record_query(&self, generation: i64, counter: &AtomicU64) {
        self.health
            .generation
            .fetch_max(generation, Ordering::Relaxed);
        counter.fetch_add(1, Ordering::Relaxed);
        self.health
            .last_operation_ms
            .store(unix_millis(), Ordering::Relaxed);
    }

    async fn stop_catch_up_task(&self) {
        let task = self.catch_up_task.lock().unwrap().take();
        if let Some(task) = task {
            task.abort();
            let _ = task.await;
        }
        self.stop_hub_tail().await;
    }

    async fn stop_store_tasks(&self) {
        self.stop_mail_sync().await;
        self.stop_head_handover().await;
        self.stop_replacement_watch().await;
        self.root_maintenance_sql.wait().await;
        self.project_folders.stop().await;
        self.stop_liveness_bus().await;
        self.stop_grant_revokes().await;
        self.stop_device_removed().await;
        self.stop_member_name_sync().await;
        self.stop_catch_up_task().await;
        self.stop_hub_tasks().await;
        self.stop_move_driver().await;
        self.stop_catalog_poll().await;
        self.stop_catalog_browse().await;
        self.stop_catalog_install_target().await;
        self.stop_session_upkeep().await;
        self.stop_bus_changes().await;
        // The catalog poller can submit SQL through the active hub log. Drain it
        // again after the poller has stopped so no new hub job can outlive stop.
        self.hub_sql.wait().await;
        // Every store install starts blocking catalog jobs (the built-in registry
        // and the starter seed) that hold a store handle; Windows cannot delete a
        // scratch folder while one is still open.
        self.catalog_sql.wait().await;
        self.served_reads.wait().await;
    }
}

#[async_trait]
impl ModuleHandler for ProjectsHandler {
    async fn on_draining(
        &self,
        _reason: subc_client_rs::RouteCloseReason,
        deadline: std::time::SystemTime,
    ) {
        // Dropping an in-flight shared-write future closes its settlement
        // channel. The blocking worker rolls back while preserving the pending
        // entry for log-read recovery, rather than holding a batch open at stop.
        self.draining.send_replace(true);
        self.provider_resolver.stop().await;
        // Drain background tasks and drop the live store handle so SQLite
        // checkpoints and removes its WAL sidecars before the module exits.
        let remaining = deadline
            .duration_since(std::time::SystemTime::now())
            .unwrap_or_default();
        let _ = tokio::time::timeout(remaining, async {
            self.stop_folder_presence().await;
            self.stop_store_tasks().await;
        })
        .await;
        let _ = self.store.lock().unwrap().take();
    }

    fn control_ops(&self) -> Vec<String> {
        vec![
            PROJECTS_ENUMERATE_CONTROL_OP.to_string(),
            PROJECTS_GENERATION_CONTROL_OP.to_string(),
        ]
    }

    async fn on_control_request(
        &self,
        op: &str,
        _body: Value,
        _cancel: tokio_util::sync::CancellationToken,
    ) -> Result<Value, subc_protocol::ErrorBody> {
        if matches!(
            op,
            PROJECTS_ENUMERATE_CONTROL_OP | PROJECTS_GENERATION_CONTROL_OP
        ) && self.health.store_refusal.damaged()
        {
            return Err(store_damage::control_refusal());
        }
        match op {
            PROJECTS_ENUMERATE_CONTROL_OP => self.control_enumerate().await,
            PROJECTS_GENERATION_CONTROL_OP => self.control_generation().await,
            _ => Err(subc_protocol::ErrorBody::new(
                "unsupported_op",
                format!("entorhinal serves no control op {op}"),
            )),
        }
    }

    async fn handle(&self, ctx: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        let started_us = (self.request_clock)();
        let key = route_key(&ctx.route_handle());
        let method = serde_json::from_slice::<WireRequest>(&body).ok();
        let peer = self
            .admission_for(key)
            .admit_peer_hub_move(method.as_ref().map(|r| r.method.as_str()));
        let outcome = if let Some(error) = self.startup_refusal() {
            HandlerError::new("store_unavailable", error).into_outcome()
        } else if let Err(error) = peer {
            error.into_outcome()
        } else if method.is_some_and(|request| watches::is_watch(&request.method)) {
            self.serve_watch(&ctx, &body, route_key(&ctx.route_handle()))
                .await
        } else {
            self.handle_served_request(&body, route_key(&ctx.route_handle()))
                .await
        };
        self.finish_request(&body, started_us, &outcome);
        outcome
    }

    async fn on_bind(&self, request: &RouteBindRequest) -> BindDecision {
        if request.scope.as_ref().is_some_and(|scope| {
            (scope.kind == ScopeKind::Federated || scope.attributes.federated.is_some())
                && scope
                    .parent_state
                    .is_some_and(|state| state != ParentState::Linked)
        }) {
            return BindDecision::reject(
                "scope_parent_not_linked",
                "the federated scope's parent link is not live",
            );
        }
        let previous = self.route_admissions().insert(
            route_key(&request.handle),
            RouteAdmission {
                handle: Some(request.handle),
                #[cfg(test)]
                bind_harness: Some(request.identity.harness.clone()),
                operator_app: request.peer.operator_app.clone(),
                caller_attestation: request.peer.caller.clone(),
                call_mode: Some(request.call_mode.clone()),
                ..RouteAdmission::from_bind(request.principal.clone(), request.scope.as_ref())
            },
        );
        if let Some(previous) = previous {
            previous.disconnected.cancel();
            previous.providers.invalidate();
        }
        BindDecision::accept()
    }

    async fn on_route_gone(&self, handle: &RouteHandle) {
        let key = route_key(handle);
        if let Some(admission) = self.route_admissions().remove(&key) {
            admission.disconnected.cancel();
            admission.providers.invalidate();
        }
        if let Some(slot) = self
            .confirmation_slot
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
        {
            if slot.route == key {
                slot.cancelled.send_replace(true);
            }
        }
    }

    async fn on_hello_ack(&self, ack: &ModuleHelloAckBody) {
        self.health
            .origin
            .set_daemon(ack.machine_id.as_ref().map(ToString::to_string));
        let descriptor = match descriptor_from_ack(ack) {
            Ok(descriptor) => descriptor,
            Err(error) => {
                *self
                    .hello_refusal
                    .error
                    .lock()
                    .unwrap_or_else(|e| e.into_inner()) = Some(error);
                self.hello_refusal.signal.notify_one();
                return;
            }
        };

        match RegistryStore::open(&descriptor) {
            Err(error) if error.is_lease_held() => {
                // The predecessor is still exiting. Retry off this path so the
                // HELLO_ACK handler and the health reply stay prompt.
                tracing::warn!(
                    target: "store",
                    "opening projects storage: {error}; retrying for up to {:.1}s",
                    self.lease_retry_budget.as_secs_f64()
                );
                self.health.store_opening.store(true, Ordering::Relaxed);
                let store = Arc::clone(&self.store);
                let health = Arc::clone(&self.health);
                let retry_budget = self.lease_retry_budget;
                let move_wake = self.move_wake.clone();
                let module_started_at = self.module_started_at;
                let catalog_poll_wake = self.catalog_poll_wake.clone();
                let catalog_sql = self.catalog_sql.clone();
                let root_maintenance_sql = self.root_maintenance_sql.clone();
                let commits = self.commits.clone();
                let catch_up_wake = self.catch_up_wake.clone();
                let project_folders = self.project_folders.clone();
                let handler = self.this.get().cloned();
                tokio::spawn(async move {
                    let outcome = retry_open_while_lease_held(&descriptor, retry_budget).await;
                    install_store_with_time(
                        &store,
                        &health,
                        &catalog_sql,
                        outcome,
                        module_started_at,
                        Instant::now,
                    );
                    // Clear "opening" only after the outcome is installed. Clearing
                    // it first left a window where health read neither opening nor
                    // ready and reported the store as failing, which the daemon
                    // counts against the module.
                    health.store_opening.store(false, Ordering::Release);
                    if let Some(handler) = handler.and_then(|handler| handler.upgrade()) {
                        handler.start_replacement_watch();
                        handler.start_mail_sync();
                    }
                    root_maintenance::start(&store, health.clone(), commits, root_maintenance_sql);
                    project_folder::recover_after_install(project_folders, &store, &health);
                    catch_up_wake.notify_one();
                    move_wake.hub_changed();
                    move_wake.notify_one();
                    move_wake.notify_waiters();
                    catalog_poll_wake.notify_one();
                });
            }
            outcome => {
                install_store_with_time(
                    &self.store,
                    &self.health,
                    &self.catalog_sql,
                    outcome.map_err(|error| {
                        store_open::OpenFailure::from_open("opening projects storage", error)
                    }),
                    self.module_started_at,
                    Instant::now,
                );
                root_maintenance::start(
                    &self.store,
                    self.health.clone(),
                    self.commits.clone(),
                    self.root_maintenance_sql.clone(),
                );
            }
        }
        self.start_replacement_watch();
        self.start_catch_up();
        self.start_head_handover();
        self.start_catalog_poll();
        self.start_catalog_browse();
        self.start_catalog_install_target();
        self.start_move_driver();
        self.move_wake.notify_one();
        self.move_wake.notify_waiters();
        self.start_session_upkeep();
        self.start_mail_sync();
        self.start_project_folder_recovery();
        // Tests that exercise the buses or role declarations start their
        // workers with fixture transports.
        #[cfg(not(test))]
        {
            self.start_folder_presence();
            self.start_member_name_sync();
            self.start_bus_changes();
            self.start_liveness_bus();
            self.start_grant_revokes();
            self.start_device_removed();
            self.start_role_declarations();
        }
    }

    async fn health(&self) -> HealthReport {
        // Health is deliberately insulated from the store mutex and database. The
        // daemon's health path must remain responsive even when a domain request is
        // blocked or the store has failed; read only cached health state here.
        // Read "opening" first, with Acquire: the retry task clears it with
        // Release only after installing the store, so once it reads false, the
        // ready and failed flags below already show the installed outcome.
        let opening = self.health.store_opening.load(Ordering::Acquire);
        let ready = self.health.store_ready.load(Ordering::Relaxed);
        let failed = self.health.store_failed.load(Ordering::Relaxed);
        let damaged = self.health.store_refusal.damaged();
        let bus_outage = self.health.local_bus.outage();
        let bus_unreachable = bus_outage.as_ref().is_some_and(|outage| outage.degraded);
        let hub_barrier_degraded = self.health.hub_membership.load(Ordering::Acquire) == 1
            && self
                .health
                .hub
                .barrier_outage()
                .is_some_and(|(_, degraded)| degraded);
        let hub_not_chosen = self.health.hub_not_chosen();
        let registry_root_unavailable = self
            .health
            .catalog
            .builtin_root_unavailable
            .load(Ordering::Relaxed);
        let default_install_failures = self.health.catalog.default_install_failures();
        let health_default_install_failures =
            catalog_poll::health_default_install_failures(&default_install_failures);
        let writer_wait = self.health.hub.writer_wait_summary();
        let degraded = |summary: &str| (HealthStatus::Degraded, Some(summary.to_owned()));
        let (status, summary) = if damaged {
            (HealthStatus::Failing, Some(store_damage::SUMMARY.into()))
        } else if opening {
            degraded("Waiting for the previous run to release the Fonsos and Projects store.")
        } else if failed || !ready {
            (
                HealthStatus::Failing,
                Some("The Fonsos and Projects store isn't open.".to_owned()),
            )
        } else if self.health.origin.is_foreign() {
            degraded("This store was copied from another computer; run `ck projects adopt-store` to use it here.")
        } else if self.health.log_state.load(Ordering::Relaxed) != 0
            || self.health.self_author_conflicts.load(Ordering::Relaxed) != 0
        {
            degraded(
                writer_wait
                    .as_deref()
                    .unwrap_or("Shared Fonso and project records aren't syncing with the hub."),
            )
        } else if self.health.move_errors.load(Ordering::Relaxed) != 0
            || self.health.move_inbox_rejected.load(Ordering::Relaxed) != 0
            || self.health.move_task_panics.load(Ordering::Relaxed) != 0
        {
            degraded("A Fonso move between computers hit an error.")
        } else if bus_unreachable {
            degraded("This computer can't reach the local message bus.")
        } else if self.health.hub.movement.join_waiting_confirmation() {
            degraded("Joining another hub waits for your confirmation on this computer.")
        } else if self.health.hub.movement.join_or_seeding() {
            degraded("Copying shared records to a new hub.")
        } else if self.health.hub.bucket_was_reset() {
            degraded("The hub's Fonso locations were reset; an operator needs to re-seed the hub.")
        } else if hub_not_chosen {
            degraded(hub_setup_health::NOT_CHOSEN_SUMMARY)
        } else if hub_barrier_degraded {
            degraded("Shared Fonso locations and role leases are waiting for the hub to catch up.")
        } else if registry_root_unavailable {
            degraded("The built-in package registry has no pinned operator root in this build.")
        } else if let Some(summary) =
            catalog_poll::default_install_summary(&health_default_install_failures)
        {
            (HealthStatus::Degraded, Some(summary))
        } else {
            (HealthStatus::Ok, self.health.replacement.summary())
        };
        let detail = if damaged {
            Some(store_damage::CODE.into())
        } else if opening {
            Some("projects storage lease is held by an exiting predecessor; retrying".to_string())
        } else if !ready {
            Some(self.health.store_refusal.get().map_or_else(
                || "projects storage is not ready".to_string(),
                |refusal| format!("store_failed: {}: {}", refusal.code, refusal.message),
            ))
        } else if !failed && bus_unreachable {
            Some("bus_unreachable".to_string())
        } else if self.health.hub.movement.breach.load(Ordering::Acquire) {
            Some("hub_invariant_breach".to_string())
        } else if writer_wait.is_some() {
            Some("writer_unknown".into())
        } else if self.health.hub.movement.join_waiting_confirmation()
            && !matches!(self.health.log_state.load(Ordering::Relaxed), 4..=6)
        {
            Some("hub_join_pending".to_string())
        } else if self.health.hub.movement.join_or_seeding()
            && !matches!(self.health.log_state.load(Ordering::Relaxed), 4..=6)
        {
            Some("hub_seeding".to_string())
        } else if self.health.hub.bucket_was_reset() {
            Some("hub_bucket_reset".to_string())
        } else if hub_not_chosen {
            Some(hub_setup_health::NOT_CHOSEN.into())
        } else if hub_barrier_degraded {
            Some("hub_not_ready".to_string())
        } else if registry_root_unavailable {
            Some(catalog_trust::REGISTRY_ROOT_UNAVAILABLE.into())
        } else {
            None
        };
        let catalog = self.health.catalog.report();
        let providers = self.provider_resolver.cache_health();
        let mut report = HealthReport {
            status,
            detail,
            summary: None,
            metrics: Some(self.health.bus_changes_metrics(self.health.cut_release_metrics(self.health.origin.metrics(self.session_upkeep.metrics(self.session_binding_metrics(json!({
                    "storeReady": ready,
                    "catalogLastSuccessMs": catalog["catalogLastSuccessMs"],
                    "catalogLastError": catalog["catalogLastError"],
                    "catalogBuiltinRootUnavailable": catalog["catalogBuiltinRootUnavailable"],
                    "catalogConsecutiveFailures": catalog["catalogConsecutiveFailures"],
                    "catalogScopesPolled": catalog["catalogScopesPolled"],
                    "defaultInstallFailures": health_default_install_failures.len(),
                    "generation": self.health.generation.load(Ordering::Relaxed),
                    "resolveCount": self.health.resolve_count.load(Ordering::Relaxed),
                    "enumerateCount": self.health.enumerate_count.load(Ordering::Relaxed),
                    "journalTailCount": self.health.journal_tail_count.load(Ordering::Relaxed),
                    "latency": self.health.latency.report(),
                    "storeUnavailable": self.health.store_unavailable.load(Ordering::Relaxed),
                    // Acquire pairs with the Release store below, so a reader that
                    // sees the flag also sees the elapsed time written before it.
                    "readyAfterMs": self
                        .health
                        .ready_recorded
                        .load(Ordering::Acquire)
                        .then(|| self.health.ready_after_ms.load(Ordering::Relaxed)),
                    "lastOperationMs": self.health.last_operation_ms.load(Ordering::Relaxed),
                    "identityLogState": enable::status_state(&self.health),
                    "lastAppliedPosition": self.health.log_applied.load(Ordering::Relaxed),
                    "lastSeenHead": self.health.log_head.load(Ordering::Relaxed),
                    "pendingWriteCount": self.health.log_pending.load(Ordering::Relaxed),
                    "lastError": enable::last_error(&self.health),
                    "lastErrorAt": enable::last_error_at(&self.health),
                    "logOwnEntriesAppliedFromLog": self.health.log_own_entries_applied.load(Ordering::Relaxed),
                    "roleRefreshFailed": false,
                    "claimRefreshed": self.health.claim_refreshed.load(Ordering::Relaxed),
                    "claimConflicts": self.health.claim_conflicts.load(Ordering::Relaxed),
                    "claimFailed": self.health.claim_failed.load(Ordering::Relaxed),
                    "claimVersionUnknown": self.health.claim_version_unknown.load(Ordering::Relaxed),
                    "claimSubjectMismatch": self.health.claim_subject_mismatch.load(Ordering::Relaxed),
                    "claimMalformed": self.health.claim_malformed.load(Ordering::Relaxed),
                    "claimError": if self.health.self_author_conflicts.load(Ordering::Relaxed) > 0 { Some("self_author_conflict") } else { None },
                    "selfAuthorConflicts": self.health.self_author_conflicts.load(Ordering::Relaxed),
                    "movesOpen": self.health.moves_open.load(Ordering::Relaxed),
                    "moveErrors": self.health.move_errors.load(Ordering::Relaxed),
                    "moveInboxRejected": self.health.move_inbox_rejected.load(Ordering::Relaxed),
                    "moveTaskPanics": self.health.move_task_panics.load(Ordering::Relaxed),
                    "moveDiscoveryNoDescriptions": self.health.move_discovery_no_descriptions.load(Ordering::Relaxed),
                    "watchesOpen": self.health.watches_open.load(Ordering::Relaxed),
                    "watchNoticesSent": self.health.watch_notices.load(Ordering::Relaxed),
                    "watchResyncsSent": self.health.watch_resyncs.load(Ordering::Relaxed),
            }))))))),
        };
        if let Some(metrics) = report.metrics.as_mut() {
            if damaged {
                metrics["causes"] = store_damage::causes();
            }
            if let Some(outage) = bus_outage {
                metrics["busUnreachableSinceMs"] = json!(outage.since_ms);
            }
            self.health.hub.report(metrics);
            metrics["roleLeasesHeld"] = json!(self.role_leases.held());
            metrics["providerCacheHits"] = json!(providers.hits);
            metrics["providerCacheMisses"] = json!(providers.misses);
            metrics["providerWatchLive"] = json!(providers.watch_live);
        }
        report.with_summary(summary)
    }

    fn config_declaration(&self) -> Option<subc_client_rs::config::ConfigDeclareRequest> {
        Some(subc_client_rs::config::ConfigDeclareRequest::new(
            entorhinal_settings_schema(),
            entorhinal_user_file(),
            Vec::new(),
        ))
    }

    async fn config_review(
        &self,
        request: subc_client_rs::config::ConfigReviewRequest,
    ) -> subc_client_rs::config::ConfigReviewReply {
        agent_requests::review(request)
    }

    async fn config_apply(
        &self,
        view: subc_client_rs::config::ConfigView,
    ) -> Result<(), Vec<String>> {
        self.agent_requests.apply(&view.effective);
        Ok(())
    }
}

impl ProjectsHandler {
    /// Add the counters of session bindings carried in moves to the health
    /// metrics: rows this machine sent, and rows it installed whole or as
    /// placeholders.
    fn session_binding_metrics(&self, mut metrics: Value) -> Value {
        for (key, counter) in [
            (
                "sessionBindingsCarried",
                &self.health.session_bindings_carried,
            ),
            (
                "sessionBindingsInstalled",
                &self.health.session_bindings_installed,
            ),
            (
                "sessionBindingsPlaceholders",
                &self.health.session_bindings_placeholders,
            ),
        ] {
            metrics[key] = json!(counter.load(Ordering::Relaxed));
        }
        metrics
    }
}

impl ProjectsHandler {
    /// Serve one request unless the module is draining. Requests are routed by
    /// how they touch the store. Ordinary shared writes go through `write_wait`,
    /// which serves cached replies, serializes database writes, and waits on the
    /// shared-log writer to send shared changes to the log. Two writes never join
    /// that writer queue, so a busy or unreachable log cannot hold them up:
    /// machine-local session registration (which `write_wait` hands to the
    /// blocking pool) and claim refresh (which has its own async branch). Queries
    /// go to `handle_request_wait` and never join the write queue either.
    async fn handle_served_request(&self, body: &[u8], key: RouteKey) -> HandlerOutcome {
        self.resume_after_store_adoption();
        let mut draining = self.draining.subscribe();
        tokio::select! {
            biased;
            _ = draining.wait_for(|stopping| *stopping) => HandlerError::new("module_draining", "module is stopping; retry interrupted work after restart").into_outcome(),
            outcome = self.handle_active_request(body, key) => outcome,
        }
    }

    #[inline(never)]
    fn handle_active_request<'a>(
        &'a self,
        body: &'a [u8],
        key: RouteKey,
    ) -> futures_util::future::BoxFuture<'a, HandlerOutcome> {
        // The draining wrapper must not carry route-local state through its
        // select, including state used only by catalog writes.
        Box::pin(self.handle_active_request_inner(body, key))
    }

    async fn handle_active_request_inner(&self, body: &[u8], key: RouteKey) -> HandlerOutcome {
        if let Ok(value) = serde_json::from_slice::<Value>(body) {
            if value.get("name").is_some() {
                return self.handle_tool_request(value, key).await;
            }
        }
        let received = tokio::time::Instant::now();
        let request = match serde_json::from_slice::<WireRequest>(body) {
            Ok(request) => request,
            Err(_) => return self.handle_request_unmeasured(body, key),
        };
        if let Some(error) = catalog_retired::refusal(&request.method, &request.params) {
            return error.into_outcome();
        }
        if mail_assignments::OPERATIONS
            .iter()
            .any(|(method, _, _)| *method == request.method)
            && request.method != mail_assignments::WATCH
        {
            return match Box::pin(self.serve_mail(&request.method, request.params, key, received))
                .await
            {
                Ok(body) => HandlerOutcome::Response(body),
                Err(error) => error.into_outcome(),
            };
        }
        if let Err(error) = self
            .admission_for(key)
            .admit_peer_hub_move(Some(&request.method))
        {
            return error.into_outcome();
        }
        if let Err(error) = self.admit_store_method(&request.method) {
            return error.into_outcome();
        }
        if request.method == store_origin::ADOPT {
            return match self.adopt_store(request.params, key, received).await {
                Ok(body) => HandlerOutcome::Response(body),
                Err(error) => error.into_outcome(),
            };
        }
        if let Err(error) = self.admit_store_method(&request.method) {
            return error.into_outcome();
        }
        if request.method == restore_ops::HERE {
            return match Box::pin(self.serve_restore_here(request.params, key, received)).await {
                Ok(body) => HandlerOutcome::Response(body),
                Err(error) => error.into_outcome(),
            };
        }
        if matches!(
            request.method.as_str(),
            restore_ops::TAKE_CHECK | restore_ops::TAKE_ALL
        ) {
            return match Box::pin(self.serve_restore_take(
                &request.method,
                request.params,
                key,
                received,
            ))
            .await
            {
                Ok(body) => HandlerOutcome::Response(body),
                Err(error) => error.into_outcome(),
            };
        }
        if matches!(
            request.method.as_str(),
            project_folder::ADD | project_folder::JOB | project_folder::CANCEL
        ) {
            return match Box::pin(self.serve_project_folder(
                &request.method,
                request.params,
                key,
                received,
            ))
            .await
            {
                Ok(body) => HandlerOutcome::Response(body),
                Err(error) => error.into_outcome(),
            };
        }
        if request.method == archive_targets::METHOD {
            return match self.served_archive_targets(request, key).await {
                Ok(body) => HandlerOutcome::Response(body),
                Err(error) => error.into_outcome(),
            };
        }
        if request.method == hub_join::REPORT {
            return match Box::pin(self.hub_join_report(request.params, key, received)).await {
                Ok(body) => HandlerOutcome::Response(body),
                Err(error) => error.into_outcome(),
            };
        }
        if request.method == hub_reconcile::REPORT {
            return match Box::pin(self.hub_reconcile_report(request.params, key, received)).await {
                Ok(body) => HandlerOutcome::Response(body),
                Err(error) => error.into_outcome(),
            };
        }
        if request.method == hub_reconcile::STATUS {
            return match self
                .hub_reconcile_status(request.params, key, received)
                .await
            {
                Ok(body) => HandlerOutcome::Response(body),
                Err(error) => error.into_outcome(),
            };
        }
        if hub_recovery::METHODS.contains(&request.method.as_str()) {
            return match Box::pin(self.serve_recovery(
                &request.method,
                request.params,
                key,
                received,
            ))
            .await
            {
                Ok(body) => HandlerOutcome::Response(body),
                Err(error) => error.into_outcome(),
            };
        }
        if hub_leave::METHODS.contains(&request.method.as_str())
            || request.method == hub_move::COMMITTED
        {
            let result = if request.method == hub_move::COMMITTED {
                self.hub_move_write(&request.method, request.params, key, received)
                    .await
            } else {
                self.hub_leave(&request.method, request.params, key, received)
                    .await
            };
            return match result {
                Ok(body) => HandlerOutcome::Response(body),
                Err(error) => error.into_outcome(),
            };
        }
        if matches!(
            request.method.as_str(),
            role_leases::ACK | role_leases::RELEASE | role_leases::YIELD
        ) {
            let result = match request.method.as_str() {
                role_leases::ACK => self.ack_role_lease(request.params, key),
                role_leases::RELEASE => self.release_role_lease(request.params, key).await,
                _ => self.yield_role_lease(request.params, key).await,
            };
            return match result {
                Ok(body) => HandlerOutcome::Response(body),
                Err(error) => error.into_outcome(),
            };
        }
        if cortexkit_role_agent_data::REQUIRED_OPS.contains(&request.method.as_str()) {
            let admission = self.admission_for(key);
            if !matches!(admission.principal, Some(Principal::Reserved { ref module_id }) if module_id == "entorhinal")
                || !admission.is_unscoped_local()
            {
                return HandlerError::new(
                    "caller_forbidden",
                    "agent-data requires an unscoped entorhinal route",
                )
                .into_outcome();
            }
            return match session_move::execute_participant(
                &self.session_move_context(),
                &request.method,
                request.params,
            )
            .await
            .and_then(encode_result)
            {
                Ok(body) => HandlerOutcome::Response(body),
                Err(error) => error.into_outcome(),
            };
        }
        if matches!(
            request.method.as_str(),
            catalog_install_target::remove::PREVIEW | catalog_install_target::remove::REMOVE
        ) {
            return match Box::pin(self.serve_remove_from_all(
                &request.method,
                request.params,
                key,
                received,
            ))
            .await
            {
                Ok(body) => HandlerOutcome::Response(body),
                Err(error) => error.into_outcome(),
            };
        }
        if catalog_use::handles(&request.method) {
            return match Box::pin(self.serve_catalog_use(
                &request.method,
                request.params,
                key,
                received,
            ))
            .await
            {
                Ok(body) => HandlerOutcome::Response(body),
                Err(error) => error.into_outcome(),
            };
        }
        if catalog_install_target::review_v2::handles(&request.method) {
            return match Box::pin(self.serve_review_v2(
                &request.method,
                request.params,
                key,
                received,
            ))
            .await
            {
                Ok(body) => HandlerOutcome::Response(body),
                Err(error) => error.into_outcome(),
            };
        }
        if request.method == catalog_auto_updates::SET {
            return match Box::pin(self.catalog_auto_updates_set(request.params, key, received))
                .await
            {
                Ok(body) => HandlerOutcome::Response(body),
                Err(error) => error.into_outcome(),
            };
        }
        if request.method == catalog_installed::METHOD {
            return match self.catalog_installed(request.params, received).await {
                Ok(body) => HandlerOutcome::Response(body),
                Err(error) => error.into_outcome(),
            };
        }
        if request.method == catalog_poll::CHECK_UPDATES {
            if let Err(error) = self.admit(&request.method, key) {
                return error.into_outcome();
            }
            return match self.catalog_check_updates(request.params).await {
                Ok(body) => HandlerOutcome::Response(body),
                Err(error) => error.into_outcome(),
            };
        }
        if request.method == catalog_install_target::GENERATION
            || (request.method == catalog_agent::ACK_ACTIVATION
                && request.params["target"] == "install")
        {
            return match Box::pin(self.catalog_install_activation(
                &request.method,
                request.params,
                key,
                received,
            ))
            .await
            {
                Ok(body) => HandlerOutcome::Response(body),
                Err(error) => error.into_outcome(),
            };
        }
        if request.method == catalog_ops::READ_BLOB {
            return match self.catalog_read_blob(request.params, key, received).await {
                Ok(body) => HandlerOutcome::Response(body),
                Err(error) => error.into_outcome(),
            };
        }
        if request.method == project_kind::PREVIEW_SEED {
            return match self.preview_kind_seed(request.params, key, received).await {
                Ok(body) => HandlerOutcome::Response(body),
                Err(error) => error.into_outcome(),
            };
        }
        if request.method == catalog_member::READ_MEMBER {
            return match self
                .catalog_read_member(request.params, key, received)
                .await
            {
                Ok(body) => HandlerOutcome::Response(body),
                Err(error) => error.into_outcome(),
            };
        }
        if request.method == project_pack::PREVIEW_SEED {
            return match self.preview_pack_seed(request.params, key, received).await {
                Ok(body) => HandlerOutcome::Response(body),
                Err(error) => error.into_outcome(),
            };
        }
        if request.method == catalog_install_target::UPDATE_PREVIEW {
            return match self
                .serve_update_preview(request.params, key, received)
                .await
            {
                Ok(body) => HandlerOutcome::Response(body),
                Err(error) => error.into_outcome(),
            };
        }
        if request.method == catalog_publish::PUBLISHABLE_SCOPES {
            return match Box::pin(self.catalog_publishable_scopes(request.params, key, received))
                .await
            {
                Ok(body) => HandlerOutcome::Response(body),
                Err(error) => error.into_outcome(),
            };
        }
        if request.method == catalog_publish::PREVIEW_RELEASE {
            return match self
                .catalog_preview_release(request.params, key, received)
                .await
            {
                Ok(body) => HandlerOutcome::Response(body),
                Err(error) => error.into_outcome(),
            };
        }
        if request.method == project_pack::PREVIEW {
            return match self
                .preview_project_pack(request.params, key, received)
                .await
            {
                Ok(body) => HandlerOutcome::Response(body),
                Err(error) => error.into_outcome(),
            };
        }
        if !MUTATING_METHODS.contains(&request.method.as_str()) {
            return self.handle_request_wait(body, key).await;
        }
        let result = if request.method == "agent.apply_avatar_manifest" {
            self.apply_avatar_manifest(request.params, key, received)
                .await
        } else if request.method == "agent.dispose_many" {
            self.dispose_many(request.params, key, received).await
        } else if request.method == project_pack::SEED {
            self.seed_packs(request.params, key, received).await
        } else if request.method == project_kind::SEED {
            self.seed_kinds(request.params, key, received).await
        } else if request.method == register_many::METHOD {
            Box::pin(self.register_many(request.params, key, received)).await
        } else if request.method == relocate_root::METHOD {
            Box::pin(self.relocate_root(request.params, key, received)).await
        } else if request.method == catalog_publish::PUBLISH {
            self.catalog_publish(request.params, key, received).await
        } else if request.method == catalog_publish::PUBLISH_RELEASE {
            self.catalog_publish_release(request.params, key, received)
                .await
        } else if catalog_publish::STATUS_WRITES.contains(&request.method.as_str()) {
            Box::pin(self.catalog_change_status(&request.method, request.params, key, received))
                .await
        } else if request.method == catalog_seed::SEED {
            self.catalog_seed(request.params, key, received).await
        } else if request.method == catalog_hire::METHOD {
            Box::pin(self.catalog_hire_prepare(request.params, key, received)).await
        } else if request.method == "agent.create" && request.params.get("install").is_some() {
            Box::pin(self.create_with_catalog_hire(request, key, received)).await
        } else if catalog_ops::WRITES.contains(&request.method.as_str()) {
            self.catalog_registry_write(&request.method, request.params, key, received)
                .await
        } else if request.method == "identity_log.enable" {
            self.enable_log(request.params, key, received).await
        } else if request.method == roles::TAKE {
            self.take_role(request.params, key, received).await
        } else if request.method == hub_residence::TAKE {
            self.take_residence(request.params, key, received).await
        } else if request.method == claims::REFRESH {
            self.refresh_agent_claims(request.params, key)
        } else if request.method == move_admission::MOVE {
            let result = self.admit_move(request.params, key, received).await;
            if result.is_ok() {
                self.start_move_driver();
                self.move_wake.notify_one();
            }
            result
        } else if matches!(
            request.method.as_str(),
            archive_ops::ARCHIVE | archive_ops::RESTORE
        ) {
            let result = if request.method == archive_ops::RESTORE {
                self.admit_restore(request.params, key, received).await
            } else {
                self.admit_archive(request.params, key, received).await
            };
            if result.is_ok() {
                self.start_move_driver();
                self.move_wake.notify_one();
            }
            result
        } else if matches!(
            request.method.as_str(),
            archive_ops::ARCHIVE_CANCEL | archive_ops::RESTORE_CANCEL
        ) {
            self.cancel_archive(&request.method, request.params, key, received)
                .await
        } else if hub_move::WRITES.contains(&request.method.as_str()) {
            self.hub_move_write(&request.method, request.params, key, received)
                .await
        } else if request.method == hub_join::APPLY {
            Box::pin(self.hub_join_apply(request.params, key, received)).await
        } else if request.method == hub_reconcile::APPLY {
            Box::pin(self.hub_reconcile_apply(request.params, key, received)).await
        } else if request.method == hub_join::CANCEL {
            Box::pin(self.hub_join_cancel(request.params, key, received)).await
        } else if request.method == move_ops::ABORT {
            self.abort_move(request.params, key, received).await
        } else if request.method == move_ops::SET_LID {
            self.set_lid_close_moves(request.params, key, received)
                .await
        } else if request.method == permissions::REVOKE {
            self.permissions_revoke_wait(request.params, key, received)
                .await
        } else {
            self.write_wait(request, key, received).await
        };
        match result {
            Ok(body) => HandlerOutcome::Response(body),
            Err(error) => error.into_outcome(),
        }
    }

    /// The same envelope/admission/response path serves SUBC and the route seam
    /// used by tests, without constructing a transport or inventing a principal.
    fn handle_request(&self, body: &[u8], key: RouteKey) -> HandlerOutcome {
        let started_us = (self.request_clock)();
        let outcome = self.handle_request_unmeasured(body, key);
        self.finish_request(body, started_us, &outcome);
        outcome
    }

    fn handle_request_unmeasured(&self, body: &[u8], key: RouteKey) -> HandlerOutcome {
        let request = match serde_json::from_slice::<WireRequest>(body) {
            Ok(request) => request,
            Err(error) => {
                return HandlerError::new(
                    "invalid_request",
                    format!("request must be JSON with method and params: {error}"),
                )
                .into_outcome();
            }
        };
        match self.execute(request, key) {
            Ok(body) => HandlerOutcome::Response(body),
            Err(error) => error.into_outcome(),
        }
    }

    fn finish_request(&self, body: &[u8], started_us: u64, outcome: &HandlerOutcome) {
        let elapsed_us = (self.request_clock)().saturating_sub(started_us);
        let request = request_operation(body);
        if matches!(
            outcome,
            HandlerOutcome::Error { code, .. }
                | HandlerOutcome::ErrorWithDetail { code, .. }
                if code == "store_unavailable"
        ) {
            self.health
                .store_unavailable
                .fetch_add(1, Ordering::Relaxed);
        }
        // A long-poll's time is mostly its intended wait for the next change, up
        // to 25 s. Timing it would report every idle poll as a slow request and
        // fill the latency buckets with waits nobody needs to fix.
        if request.long_poll {
            return;
        }
        let operation = request.operation;
        self.health
            .latency
            .record(operation, request.method.as_deref(), elapsed_us);
        if elapsed_us > SLOW_REQUEST_US {
            let op = request.method.as_deref().unwrap_or(operation.label());
            if matches!(operation, RequestOperation::Resolve) {
                tracing::warn!(
                    target: "fleet",
                    op,
                    elapsed_ms = elapsed_us as f64 / 1_000.0,
                    canonical_root = request.canonical_root.as_deref().unwrap_or("<missing>"),
                    "slow entorhinal request"
                );
            } else {
                tracing::warn!(
                    target: "fleet",
                    op,
                    elapsed_ms = elapsed_us as f64 / 1_000.0,
                    "slow entorhinal request"
                );
            }
        }
    }

    /// The principal saved when this route was bound decides whether the request
    /// is admitted, and the same value is recorded on every journal row the
    /// request writes, including the `bind_root` rows a `register` or `add_root`
    /// appends after its own row. Reading it once means the two can't disagree.
    fn execute(&self, request: WireRequest, key: RouteKey) -> Result<Vec<u8>, HandlerError> {
        self.execute_with(request, key, None)
    }

    /// `execute` with the route's capability resolution. Only the served path
    /// resolves or uses cached claimants; every other caller passes `None`.
    fn execute_with(
        &self,
        request: WireRequest,
        key: RouteKey,
        providers: Option<&sessions::ResolvedProviders>,
    ) -> Result<Vec<u8>, HandlerError> {
        if let Some(error) = catalog_retired::refusal(&request.method, &request.params) {
            return Err(error);
        }
        let (admission, session_role) = self.admit_with(&request.method, key, providers)?;
        let principal = principal_label(admission.principal.as_ref());
        // Notify after the commit, not from a poll timer. Comparing the store's
        // head also catches secondary bind_root commits and partial successes;
        // cached retries and volatile liveness updates don't wake idle readers.
        let mutating = MUTATING_METHODS.contains(&request.method.as_str());
        let before = mutating.then(|| self.with_store(RegistryStore::generation).ok());
        let result = match request.method.as_str() {
            user_profile::GET => self.user_get(request.params),
            user_profile::SET => {
                let req = user_profile::decode_set(request.params)?;
                self.with_store(|s| {
                    s.with_principal(&principal)
                        .user_set(req, (self.clock)(), None)
                })
            }
            method if memory_context::READS.contains(&method) => {
                self.memory_read(method, request.params)
            }
            project_kind::LIST => self.project_kinds(request.params),
            project_kind::GET => self.project_get_domain(request.params),
            project_kind::PREVIEW_SEED | project_kind::SEED => Err(HandlerError::new(
                "served_path_required",
                "project kind seeding requires the asynchronous served path",
            )),
            project_pack::GET => self.project_pack_read(request.params),
            project_pack::PREVIEW_SEED | project_pack::SEED | project_pack::SET_DEFAULT => {
                Err(HandlerError::new(
                    "served_path_required",
                    "default pack operations require the asynchronous served path",
                ))
            }
            memory_context::DOMAIN_WRITE => {
                self.project_domain_write(request.params, &principal)
            }
            "resolve" => self.resolve(request.params),
            "resolve_project_id" => self.resolve_project_id(request.params),
            "resolve_remote" => self.resolve_remote(request.params),
            "resolve_root_key" => self.resolve_root_key(request.params),
            "preview_attach_root" => self.preview_attach_root(request.params),
            catalog_ops::LIST => self.catalog_registry_list(request.params),
            catalog_install_target::INSTALL_STATUS => {
                self.catalog_install_status(request.params, admission.principal.as_ref())
            }
            catalog_ops::DEFAULTS => self.catalog_defaults(request.params),
            catalog_browse::AVAILABLE => self.catalog_available(request.params),
            catalog_installed::METHOD => Err(HandlerError::new(
                "served_path_required", "catalog inventory requires the asynchronous served path",
            )),
            catalog_card_status::METHOD => {
                self.catalog_card_status(request.params, admission.principal.as_ref())
            }
            catalog_publish::PUBLISHABLE_SCOPES => Err(HandlerError::new(
                "served_path_required", "checking publishable scopes requires the asynchronous served path",
            )),
            catalog_agent::ACK_ACTIVATION => Err(HandlerError::new(
                "invalid_request", "computer activation requires target: install",
            )),
            catalog_ops::ADD
            | catalog_ops::REPIN
            | catalog_ops::REMOVE
            | catalog_install_target::SET
            | catalog_hire::METHOD
            | catalog_publish::PUBLISH
            | catalog_publish::PREVIEW_RELEASE
            | catalog_publish::PUBLISH_RELEASE
            | catalog_publish::WITHDRAW
            | catalog_publish::UNWITHDRAW
            | catalog_seed::SEED
            | catalog_ops::READ_BLOB
            | catalog_member::READ_MEMBER
            | catalog_install_target::review_v2::PREPARE
            | catalog_install_target::review_v2::GET
            | catalog_install_target::review_v2::SOURCE
            | catalog_install_target::review_v2::COMPARE
            | catalog_install_target::review_v2::PICKED_GRANTS
            | catalog_install_target::review_v2::APPLY
            | catalog_install_target::review_v2::APPLY_CHECKED
            | catalog_auto_updates::SET
            | catalog_install_target::review_v2::STATUS => Err(HandlerError::new(
                "served_path_required",
                "catalog writes, release preview and blob reads require the asynchronous served path",
            )),
            "identity_log.status" => self.identity_log_status(),
            fleet_epoch_current::METHOD => self.fleet_epoch_current(request.params),
            member::SET_NAME => {
                let store = self.with_store(|s| Ok(s.clone()))?;
                member::prepare(&store, request.params)?;
                Err(HandlerError::new(
                    "served_path_required",
                    "member.set_name requires the served shared-write path",
                ))
            }
            "identity_log.enable" => Err(HandlerError::new(
                "served_path_required",
                "identity log enabling requires the asynchronous served path",
            )),
            store_origin::ADOPT => Err(HandlerError::new(
                "served_path_required",
                "store adoption requires operator confirmation on the served path",
            )),
            "placement.backfill" => Err(HandlerError::new(
                "operator_presence_unavailable",
                "placement backfill requires the served confirmation path",
            )),
            "placement.read" => {
                let request = serde_json::from_value(request.params)
                    .map_err(|e| HandlerError::new("invalid_request", e.to_string()))?;
                #[derive(Serialize)]
                struct Reply {
                    result: entorhinal_core::placement::PlacementPage,
                }
                let result =
                    self.with_store(|store| store.placement_read(request, &self.incarnation))?;
                serde_json::to_vec(&Reply { result })
                    .map_err(|e| HandlerError::new("encode_failed", e.to_string()))
            }
            "enumerate" => self.enumerate(request.params),
            "journal_tail" => self.journal_tail(request.params),
            "assign_workspace" => self.assign_workspace(request.params, &principal),
            "set_workspace_root" => self.set_workspace_root(request.params, &principal),
            workspace_approval::UNAPPROVE => {
                self.unapprove_workspace_root(request.params, &principal)
            }
            "set_owned_remotes" => self.set_owned_remotes(request.params, &principal),
            "upgrade_implicit" => self.upgrade_implicit(request.params, &principal),
            "seed_import" => self.seed_import(request.params, &principal),
            "refresh_root_key" => self.refresh_root_key(request.params, &principal),
            "rebind_root" => self.rebind_root(request.params, &principal),
            "remove_root" => self.remove_root(request.params, &principal),
            "move_root_to_new_project" => {
                let req = serde_json::from_value::<entorhinal_core::MoveRootToNewProjectRequest>(
                    request.params,
                )
                .map_err(invalid_params)?;
                let reply =
                    self.record_mutation(self.with_store(|s| {
                        s.with_principal(&principal).move_root_to_new_project(req)
                    }))?;
                self.with_store(|store| {
                    if let Err(error) = store.with_principal(&principal).bind_unbound_roots("entorhinal") {
                        tracing::warn!(target:"binding", "binding after root move failed: {error}");
                    }
                    Ok(())
                })?;
                Ok(reply)
            }
            "attach_derived_parent" => self.attach_derived_parent(request.params, &principal),
            "unapprove_root" => self.unapprove_root(request.params, &principal),
            "trust" => self.trust(request.params),
            "unapprove_project" => self.unapprove_project(request.params, &principal),
            "verify" => self.verify(),
            "rebuild" => self.rebuild(),
            permissions::LIST => self.permissions_list(request.params),
            permissions::REVOKE => self.permissions_revoke(request.params, key),
            permissions::AUDIT => self.agent_audit_list(request.params),
            sessions::REGISTER_SESSION => match session_role {
                Some(role) => self.register_session(request.params, role),
                None => Err(sessions::orchestrator_unbound(providers)),
            },
            // Reached only after `admit_with` admitted the orchestrator's
            // provider, which needs the resolution the served path supplies.
            sessions::END_SESSION => self.end_session(request.params),
            sessions::SET_SESSION_NETWORK => self.set_session_network(request.params),
            sessions::SET_DATA_REFS => self.set_data_refs(request.params),
            sessions::FOR_SESSION => self.for_session(request.params),
            sessions::SESSIONS => self.agent_sessions(request.params),
            current_sessions::QUERY => self.agent_current_sessions(request.params),
            sessions::SESSION_FOR_RUNNER => self.session_for_runner(request.params),
            sessions::SESSION_RESIDENCE => self.session_residence(request.params),
            sessions::SESSION_FOR_HARNESS => self.session_for_harness(request.params),
            sessions::SESSION_FOR_REF => self.session_for_ref(request.params),
            sessions::SESSION_LIVENESS => self.agent_session_liveness(request.params),
            retired_chats::METHOD => self.agent_retired_chats(request.params),
            roles::READ => self.role_read(request.params),
            roles::FENCE => self.role_fence(request.params),
            roles::TAKE => Err(HandlerError::new(
                "served_path_required",
                "role.take requires the asynchronous served path",
            )),
            hub_residence::TAKE => Err(HandlerError::new(
                "served_path_required",
                "agent.take requires the asynchronous served path",
            )),
            claims::WHERE => self.agent_where(request.params),
            claims::WHERE_MANY => self.agent_where_many(request.params),
            claims::WAITING_FOR => self.agent_waiting_for(request.params, admission.principal.as_ref()),
            claims::REFRESH => Err(HandlerError::new(
                "served_path_required",
                "claim refresh requires the asynchronous served path",
            )),
            move_admission::MOVE
            | archive_ops::ARCHIVE
            | archive_ops::RESTORE
            | archive_ops::ARCHIVE_CANCEL
            | archive_ops::RESTORE_CANCEL
            | move_ops::ABORT
            | move_ops::SET_LID
            | hub_move::ADMIT
            | hub_move::CANCEL => Err(HandlerError::new(
                "served_path_required",
                "move writes require the asynchronous served path",
            )),
            move_ops::STATUS => self.move_status(request.params),
            archive_ops::ARCHIVES => self.archives(request.params),
            archive_ops::ARCHIVE_STATUS => self.archive_status(
                request.params,
                entorhinal_core::move_store::MoveKind::Archive,
            ),
            archive_ops::RESTORE_STATUS => self.archive_status(
                request.params,
                entorhinal_core::move_store::MoveKind::Restore,
            ),
            archive_targets::METHOD => self.archive_targets(request.params),
            hub_membership::METHOD => self.hub_members(request.params),
            folder_presence::METHOD => self.project_computers(request.params),
            method @ (project_remove::PROJECT_PREVIEW | project_remove::WORKSPACE_PREVIEW | project_remove::MERGE_PREVIEW) => {
                self.removal_preview(method, request.params, &admission)
            }
            project_remove::REMOVALS => self.project_removals(request.params),
            project_remove::REMOVED => self.project_removed(request.params),
            agents_ever_here::METHOD => self.agents_ever_here(request.params),
            method @ (project_remove::RECEIPT | project_remove::RECEIPTS) => {
                self.project_removal_receipts(method, request.params, &admission)
            }
            hub_move::STATUS => self.hub_move_status(request.params),
            hub_join::STATUS => self.hub_join_status(request.params),
            hub_join::HISTORY => self.hub_join_history(request.params),
            hub_move::COMMITTED | hub_leave::PREVIEW | hub_leave::PREPARE | hub_leave::FINALIZE | hub_leave::ABORT => Err(HandlerError::new(
                "served_path_required",
                "hub protection writes require the asynchronous serving path",
            )),
            hub_join::REPORT | hub_join::APPLY | hub_join::CANCEL => Err(HandlerError::new(
                "hub_unavailable",
                "hub join needs the asynchronous serving path",
            )),
            hub_reconcile::REPORT | hub_reconcile::APPLY | hub_reconcile::STATUS => Err(HandlerError::new(
                "served_path_required",
                "split-history reconciliation requires the asynchronous serving path",
            )),
            move_ops::REFS => self.move_refs(request.params),
            move_ops::MOVES => self.moves(request.params),
            method if agent_ops::MUTATING_METHODS.contains(&method) => {
                if method == "agent.create" && request.params.get("install").is_some() {
                    return Err(HandlerError::new(
                        "served_path_required",
                        "Fonso creation with a catalog hire requires the asynchronous served path",
                    ));
                }
                if method == "agent.create"
                    && self.health.hub_membership.load(Ordering::Acquire) != 0
                {
                    return Err(HandlerError::new(
                        "served_path_required",
                        "hub Fonso creation requires the asynchronous served path",
                    ));
                }
                self.agent_mutation(method, request.params, &principal)
            }
            method if agent_reads::READ_METHODS.contains(&method) => {
                self.agent_read(method, request.params)
            }
            _ => Err(HandlerError {
                code: "unknown_method".to_string(),
                detail: None,
                message: format!(
                    "unknown projects method '{}', see the management manifest",
                    request.method
                ),
            }),
        };
        if mutating && before.flatten() != self.with_store(RegistryStore::generation).ok() {
            self.commits.notify_waiters();
        }
        result
    }

    fn resolve(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        let params = serde_json::from_value::<ResolveParams>(params).map_err(invalid_params)?;
        let reply = self.with_store(|store| {
            let reply = store
                .resolve_with_binding(&params.canonical_root, params.execution_binding.as_ref())?;
            if reply.root_fields.as_ref().is_some_and(|fields| {
                fields
                    .root_records
                    .iter()
                    .any(|root| root.needs_git_upgrade)
            }) {
                self.kick_root_upgrades(store);
            }
            Ok(reply)
        })?;
        self.record_query(reply.generation, &self.health.resolve_count);
        self.encode_read_result(reply)
    }

    fn resolve_project_id(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        let params =
            serde_json::from_value::<ResolveProjectIdParams>(params).map_err(invalid_params)?;
        let reply = self.with_store(|store| store.resolve_project_id(&params.project_id))?;
        self.record_query(reply.generation, &self.health.resolve_count);
        self.encode_read_result(reply)
    }

    fn enumerate(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        let params = serde_json::from_value::<EnumerateParams>(params).map_err(invalid_params)?;
        let mut reply = self.with_store(|store| {
            let reply = store.enumerate(params.workspace_id.as_deref())?;
            if reply
                .projects
                .iter()
                .filter_map(|project| project.root_records.as_ref())
                .flatten()
                .any(|root| root.needs_git_upgrade)
            {
                self.kick_root_upgrades(store);
            }
            Ok(reply)
        })?;
        entorhinal_core::fill_file_ids(&mut reply);
        self.annotate_liveness(&mut reply);
        self.record_query(reply.generation, &self.health.enumerate_count);
        self.encode_read_result(reply)
    }

    fn kick_root_upgrades(&self, store: &RegistryStore) {
        self.root_upgrades.kick(
            store,
            &self.health,
            &self.commits,
            &self.root_maintenance_sql,
        );
    }

    fn resolve_remote(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        let params =
            serde_json::from_value::<ResolveRemoteParams>(params).map_err(invalid_params)?;
        let reply = self.with_store(|store| store.resolve_remote(&params.owner, &params.repo))?;
        self.record_query(reply.generation, &self.health.resolve_count);
        self.encode_read_result(reply)
    }

    fn set_owned_remotes(&self, params: Value, principal: &str) -> Result<Vec<u8>, HandlerError> {
        let request = serde_json::from_value::<entorhinal_core::SetOwnedRemotesRequest>(params)
            .map_err(invalid_params)?;
        self.record_mutation(
            self.with_store(|s| s.with_principal(principal).set_owned_remotes(request)),
        )
    }

    fn resolve_root_key(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        let request = serde_json::from_value::<entorhinal_core::ResolveRootKeyRequest>(params)
            .map_err(invalid_params)?;
        let reply = self.with_store(|s| s.resolve_root_key(request))?;
        self.encode_read_result(reply)
    }

    fn preview_attach_root(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        let request = serde_json::from_value::<entorhinal_core::AttachRootRequest>(params)
            .map_err(invalid_params)?;
        let reply = self.with_store(|s| s.preview_attach_root(request))?;
        self.encode_read_result(reply)
    }

    fn identity_log_status(&self) -> Result<Vec<u8>, HandlerError> {
        let reply = self.with_store(RegistryStore::identity_log_status)?;
        self.encode_identity_log_status(reply)
    }

    fn encode_identity_log_status(
        &self,
        reply: entorhinal_core::IdentityLogStatus,
    ) -> Result<Vec<u8>, HandlerError> {
        enable::refresh_status(&self.health, &reply);
        let mut reply = serde_json::to_value(reply).map_err(invalid_params)?;
        reply["state"] = json!(enable::status_state(&self.health));
        if self.hub_backend_selected() {
            reply["hubReady"] = json!(self.residence().is_some_and(|residence| residence.ready()));
        }
        reply["lastError"] = json!(enable::last_error(&self.health));
        reply["lastErrorAt"] = json!(enable::last_error_at(&self.health));
        self.encode_read_result(reply)
    }

    /// `projects.enumerate` for the daemon's settings gate: the same reply as a
    /// routed `enumerate {}`, wrapped as `{op, result}`. The daemon has no route
    /// of its own, so it asks on the control channel, where only it can call.
    /// The read runs on the blocking pool under a deadline well inside the
    /// daemon's 10 s call timeout, because `fileId` stats every root on disk and
    /// a stalled volume must cost a refusal, not a hung plan.
    async fn control_enumerate(&self) -> Result<Value, subc_protocol::ErrorBody> {
        let unavailable =
            |message: &str| subc_protocol::ErrorBody::new("unavailable", message.to_string());
        let store = self
            .health
            .store_refusal
            .lookup(&self.store, || {
                HandlerError::new("unavailable", "store not open yet")
            })
            .map_err(|error| subc_protocol::ErrorBody::new(error.code, error.message))?;
        let read = tokio::task::spawn_blocking(move || {
            let mut reply = store.enumerate(None)?;
            entorhinal_core::fill_file_ids(&mut reply);
            Ok::<_, RegistryError>(reply)
        });
        let mut reply = match tokio::time::timeout(CONTROL_ENUMERATE_DEADLINE, read).await {
            Ok(Ok(Ok(reply))) => reply,
            Ok(Ok(Err(error))) if error.is_damaged() => return Err(store_damage::control_refusal()),
            Ok(Ok(Err(error))) => {
                return Err(unavailable(&format!("registry read failed: {error}")))
            }
            Ok(Err(_)) => return Err(unavailable("registry read failed")),
            Err(_) => return Err(unavailable("registry read took longer than 5 s")),
        };
        self.annotate_liveness(&mut reply);
        self.record_query(reply.generation, &self.health.enumerate_count);
        let body = self
            .encode_read_result(reply)
            .map_err(|error| unavailable(&error.message))?;
        let mut body: Value = serde_json::from_slice(&body)
            .map_err(|error| unavailable(&format!("registry reply did not encode: {error}")))?;
        Ok(json!({"op": PROJECTS_ENUMERATE_CONTROL_OP, "result": body["result"].take()}))
    }

    /// `projects.generation` for the daemon's settings gate: only the journal
    /// head and process incarnation, wrapped as `{op, result}` like
    /// `projects.enumerate`. Reads the store's journal head on the blocking pool
    /// rather than the cached health gauge (which lags behind writes applied
    /// outside `record_mutation` and only grows via `fetch_max`), and never
    /// enumerates projects or stats roots on disk.
    async fn control_generation(&self) -> Result<Value, subc_protocol::ErrorBody> {
        let unavailable =
            |message: &str| subc_protocol::ErrorBody::new("unavailable", message.to_string());
        let store = self
            .health
            .store_refusal
            .lookup(&self.store, || {
                HandlerError::new("unavailable", "store not open yet")
            })
            .map_err(|error| subc_protocol::ErrorBody::new(error.code, error.message))?;
        let read = tokio::task::spawn_blocking(move || store.generation());
        let generation = match tokio::time::timeout(CONTROL_ENUMERATE_DEADLINE, read).await {
            Ok(Ok(Ok(generation))) => generation,
            Ok(Ok(Err(error))) if error.is_damaged() => return Err(store_damage::control_refusal()),
            Ok(Ok(Err(error))) => {
                return Err(unavailable(&format!("registry read failed: {error}")))
            }
            Ok(Err(_)) => return Err(unavailable("registry read failed")),
            Err(_) => return Err(unavailable("registry read took longer than 5 s")),
        };
        let body = self
            .encode_read_result(json!({"generation": generation}))
            .map_err(|error| unavailable(&error.message))?;
        let mut body: Value = serde_json::from_slice(&body)
            .map_err(|error| unavailable(&format!("registry reply did not encode: {error}")))?;
        Ok(json!({"op": PROJECTS_GENERATION_CONTROL_OP, "result": body["result"].take()}))
    }

    /// Annotate each project with its newest activity from the trusted bucket.
    fn annotate_liveness(&self, reply: &mut entorhinal_core::EnumerateReply) {
        let state = self
            .liveness
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if !state.readable() {
            return;
        }
        for project in &mut reply.projects {
            project.last_route_activity_ms = state.project_activity(&project.project_id);
        }
    }

    fn journal_tail(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        let params = serde_json::from_value::<JournalTailParams>(params).map_err(invalid_params)?;
        let reply = self.with_store(|store| {
            store.journal_tail(params.after_seq, params.limit.unwrap_or(100))
        })?;
        self.record_query(reply.generation, &self.health.journal_tail_count);
        self.encode_read_result(reply)
    }

    #[cfg(test)]
    // Seed fixture state for tests that exercise other operations. Registration
    // tests use the served path instead and check its confirmation behavior.
    fn seed_project(&self, params: Value, principal: &str) -> Result<(), HandlerError> {
        let req = serde_json::from_value(params).map_err(invalid_params)?;
        let (before, after) = self.with_store(|store| {
            let before = store.generation()?;
            let writer = store.with_principal(principal);
            writer.register_at(req, (self.clock)())?;
            writer.bind_unbound_roots("entorhinal")?;
            Ok((before, store.generation()?))
        })?;
        self.health.generation.fetch_max(after, Ordering::Relaxed);
        if before != after {
            self.commits.notify_waiters();
        }
        Ok(())
    }
    fn set_workspace_root(&self, params: Value, principal: &str) -> Result<Vec<u8>, HandlerError> {
        let req =
            serde_json::from_value::<SetWorkspaceRootRequest>(params).map_err(invalid_params)?;
        if req.root.is_some() {
            return Err(HandlerError::new(
                "operator_presence_unavailable",
                "setting a workspace root requires the served operator confirmation path",
            ));
        }
        self.record_mutation(self.with_store(|s| {
            s.with_principal(principal)
                .set_workspace_root_at(req, (self.clock)())
        }))
    }

    fn unapprove_workspace_root(
        &self,
        params: Value,
        principal: &str,
    ) -> Result<Vec<u8>, HandlerError> {
        let req: WorkspaceApprovalRequest =
            serde_json::from_value(params).map_err(invalid_params)?;
        self.record_mutation(self.with_store(|s| {
            s.with_principal(principal)
                .unapprove_workspace_root_at(req, (self.clock)())
        }))
    }

    fn assign_workspace(&self, params: Value, principal: &str) -> Result<Vec<u8>, HandlerError> {
        let req =
            serde_json::from_value::<WorkspaceAssignmentRequest>(params).map_err(invalid_params)?;
        self.record_mutation(self.with_store(|s| {
            s.with_principal(principal)
                .with_confirmation(placement_confirmation(principal, None))
                .assign_workspace_request(req)
        }))
    }
    fn upgrade_implicit(&self, params: Value, principal: &str) -> Result<Vec<u8>, HandlerError> {
        let req =
            serde_json::from_value::<UpgradeImplicitRequest>(params).map_err(invalid_params)?;
        self.record_mutation(self.with_store(|s| {
            s.with_principal(principal)
                .with_confirmation(placement_confirmation(principal, None))
                .upgrade_implicit(req)
        }))
    }
    fn refresh_root_key(&self, params: Value, principal: &str) -> Result<Vec<u8>, HandlerError> {
        let req = serde_json::from_value::<entorhinal_core::RefreshRootKeyRequest>(params)
            .map_err(invalid_params)?;
        self.record_mutation(self.with_store(|s| s.with_principal(principal).refresh_root_key(req)))
    }
    fn rebind_root(&self, params: Value, principal: &str) -> Result<Vec<u8>, HandlerError> {
        let params = serde_json::from_value::<RebindRootParams>(params).map_err(invalid_params)?;
        self.record_mutation(self.with_store(|store| {
            store
                .with_principal(principal)
                .rebind_root(&params.root, "entorhinal")
        }))
    }

    fn remove_root(&self, params: Value, principal: &str) -> Result<Vec<u8>, HandlerError> {
        let req = serde_json::from_value::<entorhinal_core::RemoveRootRequest>(params)
            .map_err(invalid_params)?;
        self.record_mutation(self.with_store(|s| s.with_principal(principal).remove_root(req)))
    }
    fn attach_derived_parent(
        &self,
        params: Value,
        principal: &str,
    ) -> Result<Vec<u8>, HandlerError> {
        let req = serde_json::from_value::<entorhinal_core::AttachDerivedParentRequest>(params)
            .map_err(invalid_params)?;
        self.record_mutation(
            self.with_store(|s| s.with_principal(principal).attach_derived_parent(req)),
        )
    }
    fn unapprove_root(&self, params: Value, principal: &str) -> Result<Vec<u8>, HandlerError> {
        let req = serde_json::from_value::<RootApprovalParams>(params).map_err(invalid_params)?;
        let actor = req.actor.unwrap_or_else(|| "operator".to_string());
        self.record_mutation(self.with_store(|s| {
            s.with_principal(principal)
                .unapprove_root(&req.root, &actor)
        }))
    }
    fn unapprove_project(&self, params: Value, principal: &str) -> Result<Vec<u8>, HandlerError> {
        let req =
            serde_json::from_value::<ProjectApprovalParams>(params).map_err(invalid_params)?;
        let actor = req.actor.unwrap_or_else(|| "operator".to_string());
        self.record_mutation(self.with_store(|s| {
            s.with_principal(principal)
                .set_project_approval(&req.canonical_root, &actor, false)
        }))
    }
    fn trust(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        let params = serde_json::from_value::<ResolveParams>(params).map_err(invalid_params)?;
        let reply = self.with_store(|store| store.trust(&params.canonical_root))?;
        self.record_query(reply.generation, &self.health.resolve_count);
        self.encode_read_result(reply)
    }
    fn seed_import(&self, params: Value, principal: &str) -> Result<Vec<u8>, HandlerError> {
        let req = serde_json::from_value::<SeedImportRequest>(params).map_err(invalid_params)?;
        self.record_mutation(self.with_store(|s| {
            s.with_principal(principal)
                .with_confirmation(placement_confirmation(principal, None))
                .seed_import(req)
        }))
    }

    /// Refresh the health generation gauge from a mutation's wire reply, which
    /// carries the post-mutation generation. Without this the gauge reports
    /// the pre-mutation generation until the next query-side op runs.
    /// Cached retries carry an older generation; they must not lower the gauge.
    fn record_mutation(
        &self,
        result: Result<Vec<u8>, HandlerError>,
    ) -> Result<Vec<u8>, HandlerError> {
        if let Ok(blob) = &result {
            if let Ok(value) = serde_json::from_slice::<Value>(blob) {
                if let Some(generation) = value
                    .get("result")
                    .and_then(|r| r.get("generation"))
                    .and_then(Value::as_i64)
                {
                    self.health
                        .generation
                        .fetch_max(generation, Ordering::Relaxed);
                }
            }
            self.health
                .last_operation_ms
                .store(unix_millis(), Ordering::Relaxed);
        }
        result
    }
    fn verify(&self) -> Result<Vec<u8>, HandlerError> {
        let reply = self.with_store(|s| s.verify())?;
        self.encode_read_result(reply)
    }
    fn rebuild(&self) -> Result<Vec<u8>, HandlerError> {
        let reply = self.with_store(|s| s.rebuild())?;
        encode_result(reply)
    }
}

#[derive(Clone, Debug)]
struct HandlerError {
    code: String,
    message: String,
    detail: Option<Value>,
}

impl HandlerError {
    fn new(code: &str, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            detail: None,
        }
    }

    /// The underlying failure recorded in `detail.cause`, when the error wraps
    /// one (for example the vault client's message behind a failed key read).
    fn cause(&self) -> Option<&str> {
        self.detail.as_ref()?.get("cause")?.as_str()
    }

    fn into_outcome(self) -> HandlerOutcome {
        match self.detail {
            Some(detail) => HandlerOutcome::ErrorWithDetail {
                code: self.code,
                message: self.message,
                detail,
            },
            None => HandlerOutcome::Error {
                code: self.code,
                message: self.message,
            },
        }
    }
}

fn invalid_params(error: serde_json::Error) -> HandlerError {
    HandlerError {
        code: "invalid_params".to_string(),
        message: error.to_string(),
        detail: None,
    }
}

fn encode_result<T: serde::Serialize>(result: T) -> Result<Vec<u8>, HandlerError> {
    serde_json::to_vec(&json!({ "result": result })).map_err(|error| HandlerError {
        code: "encode_failed".to_string(),
        message: error.to_string(),
        detail: None,
    })
}

#[derive(Debug, Deserialize)]
struct WireRequest {
    method: String,
    #[serde(default)]
    params: Value,
}

fn request_operation(body: &[u8]) -> RequestSummary {
    let Ok(request) = serde_json::from_slice::<WireRequest>(body) else {
        return RequestSummary {
            operation: RequestOperation::Other,
            method: None,
            canonical_root: None,
            long_poll: false,
        };
    };
    let operation = RequestOperation::from_method(&request.method);
    let canonical_root = matches!(operation, RequestOperation::Resolve)
        .then(|| {
            request
                .params
                .get("canonicalRoot")
                .or_else(|| request.params.get("canonical_root"))
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .flatten();
    // `agent.changes` waits for the next change unless the caller passes
    // `wait: false`, the same default the feed handler applies. A watch stays
    // open for as long as its subscriber keeps it, often hours, so its time is
    // never a slow request either.
    let long_poll = (request.method == "agent.changes"
        && matches!(
            request.params.get("wait"),
            None | Some(Value::Null) | Some(Value::Bool(true))
        ))
        || watches::is_watch(&request.method);
    RequestSummary {
        operation,
        method: loggable_method(&request.method).map(str::to_owned),
        canonical_root,
        long_poll,
    }
}

/// What the request path records about one request for the latency counters
/// and the slow-request warning.
struct RequestSummary {
    operation: RequestOperation,
    /// The method the warning names. Most methods share the `other` latency
    /// bucket, and a warning that said only `other` could not tell an
    /// operator which request was slow.
    method: Option<String>,
    canonical_root: Option<String>,
    /// A request whose time is mostly an intended wait: an `agent.changes`
    /// call holding open for up to 25 s, or a watch held open by its
    /// subscriber.
    long_poll: bool,
}

/// The method name as the slow-request warning prints it, or `None` when the
/// caller sent something other than a short plain identifier, so the fleet log
/// never echoes arbitrary caller bytes.
fn loggable_method(method: &str) -> Option<&str> {
    (!method.is_empty()
        && method.len() <= 64
        && method
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-')))
    .then_some(method)
}

#[derive(Debug, Deserialize)]
struct ResolveParams {
    #[serde(rename = "canonicalRoot", alias = "canonical_root")]
    canonical_root: String,
    /// What a caller captured about the root an execution was admitted under.
    /// Answered in `bindingStatus` except for worktree fallback replies.
    #[serde(default, rename = "executionBinding")]
    execution_binding: Option<entorhinal_core::ExecutionBinding>,
}

#[derive(Debug, Deserialize)]
struct ProjectApprovalParams {
    #[serde(rename = "canonicalRoot")]
    canonical_root: String,
    #[serde(default)]
    actor: Option<String>,
}

#[derive(Debug, Deserialize)]
struct RootApprovalParams {
    root: String,
    #[serde(default)]
    actor: Option<String>,
}

#[derive(Deserialize)]
struct RebindRootParams {
    root: String,
}

#[derive(Debug, Deserialize)]
struct ResolveProjectIdParams {
    #[serde(rename = "projectId", alias = "project_id")]
    project_id: String,
}

#[derive(Deserialize)]
struct ResolveRemoteParams {
    owner: String,
    repo: String,
}

#[derive(Debug, Default, Deserialize)]
struct EnumerateParams {
    #[serde(rename = "workspaceId", alias = "workspace_id")]
    workspace_id: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct JournalTailParams {
    #[serde(rename = "afterSeq", alias = "after_seq", default)]
    after_seq: i64,
    #[serde(default)]
    limit: Option<i64>,
}

/// The capability identifier entorhinal provides; consumers require it by this name.
const PROJECT_IDENTITY_CAPABILITY: &str = "project-identity/v1";

/// The operator faces this binary answers to, each reached as `ck <name>`
/// through a `ck-<name>` link to this binary. Placement reads this list from
/// the printed manifest and creates or removes the links, so a new face never
/// depends on someone linking it by hand. It stays out of `ModuleManifest`
/// because the daemon has no use for it.
const CLI_FACES: [&str; 5] = ["agents", "packages", "projects", "roles", "workspaces"];

/// `--manifest` output: the module manifest plus the declared CLI faces.
fn printed_manifest() -> serde_json::Result<String> {
    let mut printed = serde_json::to_value(manifest())?;
    printed["cli_faces"] = serde_json::Value::Array(
        CLI_FACES
            .iter()
            .map(|name| serde_json::json!({"name": name, "binary": "ck-entorhinal"}))
            .collect(),
    );
    serde_json::to_string(&printed)
}

/// Audience and customer-facing labels for one entry in `PHONE_OPERATIONS`.
/// Stored as the second tuple element so each `PHONE_OPERATIONS` entry stays
/// a 2-tuple for callers that only read the operation name.
struct PhoneOperationDetails {
    audience: &'static [&'static str],
    title: &'static str,
    description: &'static str,
}

/// Management operations a paired phone (`phone`) or a desktop app paired to
/// another computer (`app`) may call. Each name must be an operation this
/// module serves. Titles and descriptions are customer-facing labels shown
/// where paired devices grant access to these operations.
const PHONE_OPERATIONS: &[(&str, PhoneOperationDetails)] = &[
    ("add_root", PhoneOperationDetails { audience: &["app"], title: "Add a root folder", description: "Add and approve a local project root after Verify it's you." }),
    ("assign_workspace", PhoneOperationDetails { audience: &["app"], title: "Assign a project to a workspace", description: "Place or unplace a project after Verify it's you." }),
    (archive_ops::ARCHIVE, PhoneOperationDetails { audience: &["app"], title: "Archive a Fonso", description: "Archive a Fonso held on this computer once its current turn finishes." }),
    (archive_ops::ARCHIVE_CANCEL, PhoneOperationDetails { audience: &["app"], title: "Cancel a Fonso archive", description: "Cancel a local archive before its data move starts." }),
    (archive_ops::ARCHIVE_STATUS, PhoneOperationDetails { audience: &["app"], title: "Check Fonso archive progress", description: "Read local archive status and progress." }),
    (archive_targets::METHOD, PhoneOperationDetails { audience: &["app", "phone"], title: "List computers for an archived Fonso", description: "See where an archive made here can be restored." }),
    (watches::ARCHIVE, PhoneOperationDetails { audience: &["app"], title: "Follow Fonso archive progress", description: "Follow a local archive live until it ends." }),
    (archive_ops::ARCHIVES, PhoneOperationDetails { audience: &["app"], title: "List Fonso archives and restores", description: "List open and the last 32 finished local archives and restores." }),
    ("agent.avatar_read", PhoneOperationDetails { audience: &["phone"], title: "View Fonso avatars", description: "Read profile pictures for up to 64 Fonsos at once." }),
    ("agent.fleet_identity", PhoneOperationDetails { audience: &["phone"], title: "List Fonsos and their placement", description: "List active Fonsos with project and workspace placement." }),
    ("agent.fleet_identity_watch", PhoneOperationDetails { audience: &["phone"], title: "Follow Fonso list changes", description: "Follow Fonso list and placement changes live." }),
    ("agent.for_session", PhoneOperationDetails { audience: &["app"], title: "Find the Fonso for a session", description: "Look up which Fonso and session reference belong to a session id." }),
    (move_admission::MOVE, PhoneOperationDetails { audience: &["app", "phone"], title: "Move a Fonso to another computer", description: "Move an idle Fonso from this computer to another computer in your fleet." }),
    (move_ops::ABORT, PhoneOperationDetails { audience: &["app", "phone"], title: "Cancel a Fonso move", description: "Cancel a move before it is final and clear its temporary state." }),
    (move_ops::STATUS, PhoneOperationDetails { audience: &["app", "phone"], title: "Check a Fonso move", description: "Read the progress, holds, and warnings for a Fonso move on this computer." }),
    (move_ops::MOVES, PhoneOperationDetails { audience: &["app", "phone"], title: "List recent Fonso moves", description: "List open Fonso moves and the last 32 finished moves on this computer." }),
    ("agent.session_for_harness", PhoneOperationDetails { audience: &["app", "phone"], title: "Find a Fonso by session id", description: "Find the Fonso, project folder, and network access history for a session." }),
    ("agent.sessions", PhoneOperationDetails { audience: &["app", "phone"], title: "List a Fonso's sessions", description: "List a Fonso's recent sessions with their activity status and network access." }),
    ("agent.sessions_watch", PhoneOperationDetails { audience: &["app"], title: "Follow a Fonso's session changes", description: "Follow session binding changes and moves live." }),
    (current_sessions::QUERY, PhoneOperationDetails { audience: &["app", "phone"], title: "List current Fonso chats", description: "List the current chats held on this computer." }),
    (current_sessions::WATCH, PhoneOperationDetails { audience: &["app", "phone"], title: "Follow current Fonso chats", description: "Follow changes to this computer's list of current chats." }),
    ("agent.where", PhoneOperationDetails { audience: &["phone"], title: "Find where a Fonso is running", description: "See which computer is holding a Fonso and whether that location is known." }),
    ("agent.where_many", PhoneOperationDetails { audience: &["phone"], title: "Find where several Fonsos are", description: "See which computers are holding up to 64 Fonsos, in the order you ask." }),
    ("agent.where_watch", PhoneOperationDetails { audience: &["phone"], title: "Follow Fonso locations", description: "Follow changes to which computers hold your Fonsos." }),
    ("approve_project", PhoneOperationDetails { audience: &["app", "phone"], title: "Approve a project", description: "Approve every folder of a project after Verify it's you." }),
    ("approve_projects", PhoneOperationDetails { audience: &["app", "phone"], title: "Approve several projects", description: "Approve remaining folders of up to 100 projects with one Verify it's you." }),
    ("approve_root", PhoneOperationDetails { audience: &["app", "phone"], title: "Approve a project folder", description: "Approve a project folder for autonomous work after Verify it's you." }),
    ("approve_root_confirmed", PhoneOperationDetails { audience: &["app", "phone"], title: "Confirm and approve a project folder", description: "Approve a project folder after Verify it's you if unchanged." }),
    (workspace_approval::APPROVE, PhoneOperationDetails { audience: &["app", "phone"], title: "Approve a workspace folder", description: "Approve a workspace's current folder on this computer after Verify it's you." }),
    (workspace_approval::APPROVE_CONFIRMED, PhoneOperationDetails { audience: &["app", "phone"], title: "Confirm and approve a workspace folder", description: "Approve a workspace folder after Verify it's you if unchanged." }),
    ("attach_root", PhoneOperationDetails { audience: &["app", "phone"], title: "Attach a folder to a project", description: "Attach a local folder to a project root and approve it after Verify it's you." }),
    (catalog_install_target::SET, PhoneOperationDetails { audience: &["phone"], title: "Add, remove, or update packages", description: "Change local packages after Verify it's you." }),
    (catalog_install_target::UPDATE_PREVIEW, PhoneOperationDetails { audience: &["phone"], title: "Preview package updates", description: "See verified file changes and affected package usage." }),
    (catalog_installed::METHOD, PhoneOperationDetails { audience: &["app", "phone", "simulator"], title: "List installed packages", description: "List local packages and the Fonsos that use them." }),
    (catalog_auto_updates::SET, PhoneOperationDetails { audience: &["app", "phone"], title: "Turn automatic package updates on or off", description: "Change fleet-wide package auto-updates after Verify it's you." }),
    (catalog_poll::CHECK_UPDATES, PhoneOperationDetails { audience: &["app", "phone"], title: "Check for package updates", description: "Start or join a local check for installable updates." }),
    (catalog_install_target::review_v2::APPLY, PhoneOperationDetails { audience: &["app", "phone"], title: "Apply a reviewed package change", description: "Apply a reviewed package change after Verify it's you." }),
    (catalog_install_target::review_v2::APPLY_CHECKED, PhoneOperationDetails { audience: &["app", "phone"], title: "Apply a reviewed install or update", description: "Apply a reviewed install or update after Verify it's you." }),
    (catalog_install_target::review_v2::COMPARE, PhoneOperationDetails { audience: &["app", "phone"], title: "Compare files in a package review", description: "Compare verified files across the two reviewed versions." }),
    (catalog_install_target::review_v2::GET, PhoneOperationDetails { audience: &["app", "phone"], title: "Read a package review", description: "Read a saved install or update review by ID." }),
    (catalog_install_target::review_v2::PICKED_GRANTS, PhoneOperationDetails { audience: &["app", "phone"], title: "Read the permissions to sign", description: "Read the selected permissions ready to sign." }),
    (catalog_install_target::review_v2::PREPARE, PhoneOperationDetails { audience: &["app", "phone"], title: "Prepare a package review", description: "Review a proposed package install, update, or removal." }),
    (catalog_install_target::review_v2::SOURCE, PhoneOperationDetails { audience: &["app", "phone"], title: "Read a script in a package review", description: "Inspect a reviewed script before applying it." }),
    (catalog_install_target::review_v2::STATUS, PhoneOperationDetails { audience: &["app", "phone"], title: "Check a package review result", description: "Read the apply result by request key or review ID." }),
    (catalog_publish::PREVIEW_RELEASE, PhoneOperationDetails { audience: &["app", "phone"], title: "Preview a package release", description: "Pack and check package folders on this computer to preview a release." }),
    (catalog_publish::PUBLISH_RELEASE, PhoneOperationDetails { audience: &["app", "phone"], title: "Publish a package release", description: "Sign and upload a previewed release after Verify it's you." }),
    (catalog_publish::PUBLISHABLE_SCOPES, PhoneOperationDetails { audience: &["app", "phone"], title: "List publisher scopes you can use", description: "List scopes you can publish to from this computer." }),
    (watches::CATALOG_INSTALLED, PhoneOperationDetails { audience: &["app", "phone", "simulator"], title: "Follow installed package changes", description: "Follow local package changes live." }),
    ("enumerate", PhoneOperationDetails { audience: &["app", "phone"], title: "List projects and workspaces", description: "List registered projects, their workspaces and tags." }),
    (folder_presence::METHOD, PhoneOperationDetails { audience: &["app", "phone"], title: "List computers with project folders", description: "See where project and workspace folders are held." }),
    (watches::PROJECT_COMPUTERS, PhoneOperationDetails { audience: &["app", "phone"], title: "Follow project computer changes", description: "Follow changes to project and workspace computers live." }),
    (mail_assignments::READ, PhoneOperationDetails { audience: &["phone"], title: "See which mail a Fonso reads", description: "See assigned addresses and whether the mail limit is confirmed." }),
    (mail_assignments::WATCH, PhoneOperationDetails { audience: &["phone"], title: "Keep the Mail page up to date", description: "Follow changes to assigned addresses and mail limits." }),
    (mail_assignments::PREPARE, PhoneOperationDetails { audience: &["phone"], title: "Review a change to assigned mail", description: "See what a proposed mail change would do before saving it." }),
    (mail_assignments::COMMIT, PhoneOperationDetails { audience: &["phone"], title: "Change which mail a Fonso reads", description: "Save a reviewed mail change, with Verify it's you when needed." }),
    (mail_assignments::RESULT, PhoneOperationDetails { audience: &["phone"], title: "Check whether a mail change was saved", description: "See what happened to a mail change started by this phone." }),
    (project_folder::ADD, PhoneOperationDetails { audience: &["app"], title: "Create or clone a project folder", description: "Create or clone a project folder under an approved workspace folder after Verify it's you." }),
    (project_folder::JOB, PhoneOperationDetails { audience: &["app"], title: "Check a project folder task", description: "Read folder creation or cloning progress and results." }),
    (project_folder::WATCH, PhoneOperationDetails { audience: &["app"], title: "Follow project folder tasks", description: "Follow local project folder tasks live." }),
    (project_folder::CANCEL, PhoneOperationDetails { audience: &["app"], title: "Cancel a project folder task", description: "Cancel folder creation or cloning and clear temporary files." }),
    (project_pack::CLEAR, PhoneOperationDetails { audience: &["phone"], title: "Clear a project's memory pack", description: "Remove a project's recorded memory pack after Verify it's you." }),
    ("project.get_domain", PhoneOperationDetails { audience: &["phone"], title: "Read a project's kind", description: "Read a project's recorded kind, or null if it has no kind set." }),
    ("project.get_pack", PhoneOperationDetails { audience: &["phone"], title: "Read a project's memory pack", description: "Read a project's memory pack and whether it is available here." }),
    ("project.kinds", PhoneOperationDetails { audience: &["phone"], title: "List project kinds", description: "List available project kinds, their titles, and their default memory packs." }),
    (project_pack::PREVIEW, PhoneOperationDetails { audience: &["phone"], title: "Preview a memory pack change", description: "Preview a project's new memory pack and how many memories upkeep would skip." }),
    ("project.set_domain", PhoneOperationDetails { audience: &["phone"], title: "Set a project's kind", description: "Set or clear a project's kind after Verify it's you." }),
    (project_pack::SET, PhoneOperationDetails { audience: &["phone"], title: "Set a project's memory pack", description: "Assign an installed memory pack to a project after Verify it's you." }),
    (project_remove::PROJECT_PREVIEW, PhoneOperationDetails { audience: &["app", "phone"], title: "Preview removing a project", description: "Review project removal and data choices without deleting files." }),
    (project_remove::WORKSPACE_PREVIEW, PhoneOperationDetails { audience: &["app", "phone"], title: "Preview removing a workspace", description: "Review workspace removal while keeping projects and files." }),
    (project_remove::PROJECT, PhoneOperationDetails { audience: &["app", "phone"], title: "Remove a project registration", description: "Unregister a project without deleting its files or folders." }),
    (project_remove::WORKSPACE, PhoneOperationDetails { audience: &["app", "phone"], title: "Remove a workspace", description: "Remove a reviewed workspace, keeping projects and files." }),
    (project_remove::MERGE_PREVIEW, PhoneOperationDetails { audience: &["app", "phone"], title: "Preview merging two projects", description: "Review a project merge and folder changes without moving files." }),
    (project_remove::MERGE, PhoneOperationDetails { audience: &["app", "phone"], title: "Merge two projects", description: "Merge a project into another project you previewed, keeping all folders and files." }),
    (project_remove::REMOVED, PhoneOperationDetails { audience: &["app", "phone"], title: "List removed projects", description: "List previously removed projects with their last known names and removal times." }),
    (project_remove::RECEIPT, PhoneOperationDetails { audience: &["app"], title: "Read a project removal receipt", description: "Read a past removal's result and choices by ID." }),
    (project_remove::RECEIPTS, PhoneOperationDetails { audience: &["app"], title: "List project removal receipts", description: "List removal outcomes, optionally for one project." }),
    ("register", PhoneOperationDetails { audience: &["app", "phone"], title: "Register a project", description: "Register a project after Verify it's you. From a phone, create a project without folders." }),
    (record_creation::WORKSPACE, PhoneOperationDetails { audience: &["app", "phone"], title: "Create a workspace", description: "Create a named workspace after Verify it's you." }),
    (register_many::METHOD, PhoneOperationDetails { audience: &["app"], title: "Register several projects", description: "Register up to 200 projects and create their new workspaces with one Verify it's you." }),
    (relocate_root::METHOD, PhoneOperationDetails { audience: &["app"], title: "Locate a moved project folder", description: "Replace and approve a project's folder on this computer after Verify it's you." }),
    ("remove_root", PhoneOperationDetails { audience: &["app"], title: "Remove a root folder", description: "Remove a root folder from a project, retiring its binding and worker containers." }),
    ("resolve", PhoneOperationDetails { audience: &["app"], title: "Find the project for a folder", description: "Find which registered project and root folder contain a given folder path." }),
    ("set_workspace_root", PhoneOperationDetails { audience: &["app"], title: "Set a workspace's root folder", description: "Set and approve a workspace's folder on this computer, or clear its folder." }),
    ("user.get", PhoneOperationDetails { audience: &["phone"], title: "Read your profile and preferences", description: "Read your shared profile and project or workspace expertise." }),
    ("user.set", PhoneOperationDetails { audience: &["phone"], title: "Update your profile", description: "Share updated name, pronouns, time zone or expertise with your Fonsos." }),
];

/// The provider-owned entries entorhinal requests in its manifest.
///
/// `callosum` names the paired operations Connected Devices grants. `claustrum`
/// is the Credential Vault grant entorhinal declares for GitHub clones: the
/// vault reads that entry verbatim (`v` must be 1, `grants` holds at most 32
/// entries), and only `reserved:entorhinal` may declare `installation_token`,
/// only with the `opaque:cortexkit-github` selector. The daemon attests this
/// approved entry when entorhinal binds to the vault, so cloning a repository
/// from a connected GitHub installation works without a hand-made grant.
fn provider_declarations() -> subc_protocol::provider_declarations::ProviderDeclarations {
    let operations: Vec<_> = PHONE_OPERATIONS
        .iter()
        .map(|(name, details)| {
            serde_json::json!({
                "surface": "management",
                "name": name,
                "audience": details.audience,
                "title": details.title,
                "description": details.description,
            })
        })
        .collect();
    serde_json::from_value(serde_json::json!({
        "callosum": {"version": 1, "phone_operations": operations},
        "claustrum": {"v": 1, "grants": [{"exact": "opaque:cortexkit-github", "operation": "installation_token"}]}
    }))
    .expect("the provider declarations are a JSON object keyed by module id")
}

fn manifest() -> ModuleManifest {
    ModuleManifest::builder(MODULE_ID, env!("CARGO_PKG_VERSION"))
    // The name `ck`, the desktop and the phone show for this module.
    .display_name(Some("Fonsos and Projects".into()))
    .expect("the display name is short plain text")
    // The project's own name, shown under the display name in Settings.
    .module_name(Some("Entorhinal".into()))
    .expect("the module name is short plain text")
    // The Lucide icon the apps draw beside the module in Settings.
    .icon("folder-kanban")
    .expect("the icon is a Lucide name")
    .protocol_ver(PROTOCOL_VERSION)
    // The SDK registers over the private channel the daemon hands a launched
    // module, and entorhinal names no consumer identity on its own calls, so
    // a settings-protected install can admit it.
    .registration_channel(true)
    // Entorhinal runs only its own code in this process, so the daemon can
    // publish the operations declared below without a per-install approval.
    .hosts_third_party_code(false)
    // The operations the phone and a remotely paired desktop call. Connected
    // Devices grants exactly these, with no hand-made access list.
    .provider_declarations(Some(provider_declarations()))
    .provides(vec![ProviderRole::ManagementSurface {
            operations: vec![
                management_operation("project.set_domain", ManagementOperationKind::Mutate, "Set or clear a project's opaque memory domain; Direct and paired phones require Verify it's you, executive may relay."),
                management_operation(project_kind::GET, ManagementOperationKind::Query, "Read a project's recorded kind (memory domain), or null when unset."),
                management_operation(project_kind::LIST, ManagementOperationKind::Query, "List project kinds from held signed defaults and locally installed project memory packs."),
                management_operation(project_kind::PREVIEW_SEED, ManagementOperationKind::Query, "List projects with no kind and the plan digest (Direct only)."),
                management_operation(project_kind::SEED, ManagementOperationKind::Mutate, "Set the kind of projects from an unchanged preview after one Verify it's you (Direct)."),
                management_operation(project_pack::GET, ManagementOperationKind::Query, "Read the recorded memory pack and machine-local availability for a project."),
                management_operation(project_pack::PREVIEW, ManagementOperationKind::Query, "Preview the target project memory pack and the number of memories its upkeep would skip."),
                management_operation(project_pack::SET, ManagementOperationKind::Mutate, "Set an installed project memory pack by name after Verify it's you on the computer or paired phone."),
                management_operation(project_pack::SET_DEFAULT, ManagementOperationKind::Mutate, "Set the signed first-party default for a project with an unset pack, without Verify it's you."),
                management_operation(project_pack::PREVIEW_SEED, ManagementOperationKind::Query, "List projects with a domain and an unset pack, with each eligible default or skip reason and the plan digest."),
                management_operation(project_pack::SEED, ManagementOperationKind::Mutate, "Record defaults from an unchanged preview after one Verify it's you (Direct)."),
                management_operation(project_pack::CLEAR, ManagementOperationKind::Mutate, "Clear a project's recorded memory pack after Verify it's you on the computer or paired phone."),
                management_operation("context.project", ManagementOperationKind::Query, "Read the resolved project, its memory policy and workspace membership digest in one snapshot."),
                management_operation("context.session", ManagementOperationKind::Query, "Read Fonso identity, active install pins, catalog generations and cached whereabouts in one snapshot."),
                management_operation(fleet_epoch_current::METHOD, ManagementOperationKind::Query, "Read the locally cached committed hub epoch and highest committed fleet key in this computer's vault."),
                management_operation(catalog_ops::ADD, ManagementOperationKind::Mutate, "Add a machine-local HTTPS registry and pinned key (Direct only, after Verify it's you)."),
                management_operation(catalog_ops::REPIN, ManagementOperationKind::Mutate, "Append a replacement registry key (Direct only, after Verify it's you)."),
                management_operation(catalog_ops::REMOVE, ManagementOperationKind::Mutate, "Remove a registry, mappings and held state (Direct only, after Verify it's you)."),
                management_operation(catalog_ops::LIST, ManagementOperationKind::Query, "List this machine's catalog registries, scopes and pinned key chains."),
                management_operation(catalog_ops::DEFAULTS, ManagementOperationKind::Query, "Read the held verified CortexKit domain-to-pack defaults without contacting the registry."),
                management_operation(catalog_browse::AVAILABLE, ManagementOperationKind::Query, "Read cached first-party @cortexkit packages from the public catalog with live installed flags, without contacting the registry inline (Direct or reserved:prefrontal only)."),
                 management_operation(catalog_installed::METHOD, ManagementOperationKind::Query, "List the computer install lock and each package's fleet users without contacting the registry."),
                 management_operation(catalog_poll::CHECK_UPDATES, ManagementOperationKind::Query, "Start or join a check for installable catalog updates on this computer without waiting for the registry."),
                management_operation(catalog_ops::READ_BLOB, ManagementOperationKind::Query, "Read verified package chunks; requires a catalog consumer kind capability in the daemon catalog."),
                management_operation(catalog_member::READ_MEMBER, ManagementOperationKind::Query, "Read chunks of a verified package member listed in the manifest; requires a catalog consumer kind capability in the daemon catalog."),
                management_operation(catalog_install_target::GENERATION, ManagementOperationKind::Query, "Read current and ready computer generations, filtered to the caller's catalog consumer kinds."),
                management_operation(catalog_install_target::INSTALL_STATUS, ManagementOperationKind::Query, "Read this computer's install generation and skipped packages."),
                management_operation(catalog_use::USED_BY, ManagementOperationKind::Query, "List a catalog package's fleet users (Direct or reserved module routes)."),
                management_operation(catalog_use::SET, ManagementOperationKind::Mutate, "Record a use of an installed package (owner must match the reserved caller: basal, prefrontal, plexus or cerebellum)."),
                management_operation(catalog_use::CLEAR, ManagementOperationKind::Mutate, "Clear a use of an installed package incarnation (owner must match the reserved caller: basal, prefrontal, plexus or cerebellum)."),
                management_operation(catalog_use::SYNC, ManagementOperationKind::Mutate, "Report package uses for the listed users (owner must match the reserved caller: basal, prefrontal, plexus or cerebellum)."),
                    management_operation(catalog_install_target::UPDATE_PREVIEW, ManagementOperationKind::Query, "Preview verified file changes and use of packages affected by a computer-wide update."),
                     management_operation(catalog_install_target::SET, ManagementOperationKind::Mutate, "Change computer-wide package roots after Verify it's you."),
                     management_operation(catalog_install_target::review_v2::PREPARE, ManagementOperationKind::Query, "Prepare a read-only install review v2 for one add, update or removal; stores only the machine-local review."),
                     management_operation(catalog_install_target::review_v2::GET, ManagementOperationKind::Query, "Read a stored install review v2 by id."),
                     management_operation(catalog_install_target::review_v2::SOURCE, ManagementOperationKind::Query, "Read a script a review names, in chunks, re-verified against the review."),
                     management_operation(catalog_install_target::review_v2::COMPARE, ManagementOperationKind::Query, "Compare the verified files of a package between a review's exact from and to archives."),
                     management_operation(catalog_install_target::review_v2::PICKED_GRANTS, ManagementOperationKind::Query, "Build the permissions behind the ticked options of an install review, for the asking device to sign."),
                     management_operation(catalog_install_target::review_v2::APPLY, ManagementOperationKind::Mutate, "Apply an install review v2 on a computer after Verify it's you on the asking device. Phones must use catalog.review_apply_checked."),
                     management_operation(catalog_install_target::review_v2::APPLY_CHECKED, ManagementOperationKind::Mutate, "Apply an install, update, or approve_here review. Asks for Verify it's you on the asking device for a new approval, unless that device already signed its permissions. Does not apply removal reviews."),
                     management_operation(catalog_install_target::review_v2::STATUS, ManagementOperationKind::Query, "Read the outcome of an install review apply attempt by request key or review id."),
                     management_operation(catalog_auto_updates::SET, ManagementOperationKind::Mutate, "Change the fleet's automatic package updates setting after Verify it's you on the asking device."),
                     management_operation(catalog_install_target::remove::PREVIEW, ManagementOperationKind::Query, "List the fleet uses and project pack resets that would result from removing a root."),
                     management_operation(catalog_install_target::remove::REMOVE, ManagementOperationKind::Mutate, "Detach fleet uses and remove a root after Verify it's you (Direct)."),
                management_operation(catalog_card_status::METHOD, ManagementOperationKind::Query, "Read this computer's saved install card or review proof as Basal, Prefrontal, or a consumer named by the proof."),
                 management_operation(catalog_agent::ACK_ACTIVATION, ManagementOperationKind::Mutate, "Acknowledge activation of a computer install generation (catalog consumers)."),
                management_operation(catalog_hire::METHOD, ManagementOperationKind::Mutate, "Prepare a persona install review for a Fonso being hired (reserved:prefrontal only)."),
                management_operation(catalog_publish::PUBLISH, ManagementOperationKind::Mutate, "Pack and check a local package, confirm publication through Verify it's you, sign through the vault and upload durably retryable bytes (Direct only)."),
                management_operation(catalog_publish::PUBLISHABLE_SCOPES, ManagementOperationKind::Query, "List the publisher scopes whose vault keys are current at this computer's mapped registries (Direct or an unclaimed paired Desktop or phone)."),
                management_operation(catalog_publish::PREVIEW_RELEASE, ManagementOperationKind::Query, "Pack and check package folders on this computer, returning a sorted package list and its digest (Direct or an unclaimed paired Desktop or phone)."),
                management_operation(catalog_publish::PUBLISH_RELEASE, ManagementOperationKind::Mutate, "Confirm a previewed release on the asking device, then sign and upload its packages and report each outcome (Direct or an unclaimed paired Desktop or phone)."),
                management_operation(catalog_publish::WITHDRAW, ManagementOperationKind::Mutate, "Withdraw a published package version from its registry with a published reason, after Verify it's you (Direct only)."),
                management_operation(catalog_publish::UNWITHDRAW, ManagementOperationKind::Mutate, "Make a withdrawn package version available again in its registry, after Verify it's you (Direct only)."),
                management_operation(catalog_seed::SEED, ManagementOperationKind::Mutate, "Verify an offline starter bundle and seed content and initial status only (Direct only, without Verify it's you)."),
                management_operation(
                    "resolve",
                    ManagementOperationKind::Query,
                    "Resolve a filesystem path to its registered or implicit project identity.",
                ),
                management_operation(permissions::LIST, ManagementOperationKind::Query,
                    "List live local standing grants (Direct or reserved:cingulate only)."),
                management_operation(permissions::REVOKE, ManagementOperationKind::Mutate,
                    "Revoke a local standing grant without Verify it's you (Direct or reserved:cingulate only)."),
                management_operation(permissions::AUDIT, ManagementOperationKind::Query,
                    "Page the local Fonso authorization audit (Direct or reserved:callosum only)."),
                management_operation(
                    "resolve_project_id",
                    ManagementOperationKind::Query,
                    "Look up a project by its durable project id and return its registration record.",
                ),
                management_operation(folder_presence::METHOD, ManagementOperationKind::Query,
                    "List current fleet computers that have project or workspace folders, without paths or approvals."),
                management_operation(user_profile::GET, ManagementOperationKind::Query,
                    "Read the shared user profile, scoped expertise and an opaque change token (profile renderers or Direct only)."),
                management_operation(user_profile::SET, ManagementOperationKind::Mutate,
                    "Set or clear one shared user profile field. Core, callosum and trusted Alfonso Desktop skip Verify it's you; the terminal and Fonso shells ask for it."),
                management_operation(
                    "resolve_remote",
                    ManagementOperationKind::Query,
                    "Find the project owning a GitHub repository through its live owned remotes.",
                ),
                management_operation(
                    "resolve_root_key",
                    ManagementOperationKind::Query,
                    "List local roots mapped to a project's machine-neutral root key.",
                ),
                management_operation(
                    "preview_attach_root",
                    ManagementOperationKind::Query,
                    "Match a checkout to an existing project and root key without attaching it.",
                ),
                management_operation(
                    "identity_log.status",
                    ManagementOperationKind::Query,
                    "Read local identity log state, progress and pending-write count without contacting engram.",
                ),
                management_operation(
                    "identity_log.enable",
                    ManagementOperationKind::Mutate,
                    "Enable the shared identity log or join it (operator only).",
                ),
                management_operation("placement.read", ManagementOperationKind::Query,
                    "Page shared project placement facts in insertion order (open to every principal)."),
                management_operation("placement.backfill", ManagementOperationKind::Mutate,
                    "Share this machine's journal placement history once (Direct only, after Verify it's you)."),
                management_operation(
                    store_origin::ADOPT,
                    ManagementOperationKind::Mutate,
                    "Adopt a foreign store after Verify it's you (Direct only).",
                ),
                management_operation(
                    member::SET_NAME,
                    ManagementOperationKind::Mutate,
                    "Set this identity-log member's display name (Direct only).",
                ),
                management_operation(
                    "enumerate",
                    ManagementOperationKind::Query,
                    "List all registered projects with workspace assignments and tags.",
                ),
                management_operation(
                    "journal_tail",
                    ManagementOperationKind::Query,
                    "Read the newest registry journal entries for operator inspection.",
                ),
                management_operation(
                    "register",
                    ManagementOperationKind::Mutate,
                    "After Verify it's you, register a project and approve roots that can be bound.",
                ),
                management_operation(record_creation::WORKSPACE, ManagementOperationKind::Mutate, "Create a workspace after Verify it's you."),
                management_operation(
                    register_many::METHOD,
                    ManagementOperationKind::Mutate,
                    "After one Verify it's you, create new workspaces and register up to 200 projects, approving roots that can be bound and reporting each entry's outcome.",
                ),
                management_operation(
                    relocate_root::METHOD,
                    ManagementOperationKind::Mutate,
                    "Replace and approve a project's folder on this computer without changing its project identity.",
                ),
                management_operation(
                    project_folder::ADD,
                    ManagementOperationKind::Mutate,
                    "After Verify it's you, start creating or cloning a project folder under its workspace's approved folder on this computer.",
                ),
                management_operation(
                    project_folder::JOB,
                    ManagementOperationKind::Query,
                    "Read the state, progress, and outcome of a project folder job on this computer.",
                ),
                management_operation(
                    project_folder::WATCH,
                    ManagementOperationKind::Query,
                    "Watch for changes to project folder jobs on this computer.",
                ),
                management_operation(
                    project_folder::CANCEL,
                    ManagementOperationKind::Mutate,
                    "Stop a project folder job before registration and remove its staging checkout.",
                ),
                management_operation(
                    "assign_workspace",
                    ManagementOperationKind::Mutate,
                    "Move a project to a workspace or clear its placement. Paired desktops ask for Verify it's you on the asking computer.",
                ),
                management_operation(
                    "set_workspace_root",
                    ManagementOperationKind::Mutate,
                    "Set and approve a workspace root, or clear it with a null root. Clearing asks for Verify it's you only for a paired desktop.",
                ),
                management_operation(
                    workspace_approval::APPROVE,
                    ManagementOperationKind::Mutate,
                    "After Verify it's you, approve the workspace's current root folder.",
                ),
                management_operation(
                    workspace_approval::APPROVE_CONFIRMED,
                    ManagementOperationKind::Mutate,
                    "After a required Verify it's you, approve the workspace's current root folder when the expected file ID matches.",
                ),
                management_operation(
                    workspace_approval::UNAPPROVE,
                    ManagementOperationKind::Mutate,
                    "Direct only: revoke approval of the workspace root without Verify it's you.",
                ),
                management_operation(
                    "set_owned_remotes",
                    ManagementOperationKind::Mutate,
                    "Replace a root's owned remote names, or reset to origin with null.",
                ),
                management_operation(
                    "upgrade_implicit",
                    ManagementOperationKind::Mutate,
                    "Promote an implicit (path-derived) project to a registered one, keeping its id.",
                ),
                management_operation(project_remove::PROJECT_PREVIEW, ManagementOperationKind::Query, "Preview removing a project registration and bind any reviewed owner selections to the affected computers and confirmation text."),
                management_operation(project_remove::WORKSPACE_PREVIEW, ManagementOperationKind::Query, "Preview removing a workspace and leaving its projects registered without a workspace."),
                management_operation(project_remove::PROJECT, ManagementOperationKind::Mutate, "Confirm project registration removal and record any reviewed owner selections for the responsible modules; does not delete files."),
                management_operation(project_remove::WORKSPACE, ManagementOperationKind::Mutate, "Confirm and remove the previewed workspace, keeping its projects and all files."),
                management_operation(project_remove::MERGE_PREVIEW, ManagementOperationKind::Query, "Preview merging a project registration and reassigning its folders without changing any files."),
                management_operation(project_remove::MERGE, ManagementOperationKind::Mutate, "Confirm and merge the source project into the previewed successor, keeping all folders and files."),
                management_operation(project_remove::REMOVALS, ManagementOperationKind::Query, "Read the local journal cursor of removed and merged project IDs; Direct or reserved:magic-context."),
                management_operation(project_remove::REMOVED, ManagementOperationKind::Query, "List previously removed projects with their last known names and removal times."),
                management_operation(agents_ever_here::METHOD, ManagementOperationKind::Query, "Check whether any Fonso has ever lived on this computer."),
                management_operation(project_remove::RECEIPT, ManagementOperationKind::Query, "Read a project removal receipt by removal ID. Reserved modules see only their own review entries."),
                management_operation(project_remove::RECEIPTS, ManagementOperationKind::Query, "List project removal receipts, optionally for one project. Reserved modules see only their own review entries."),
                management_operation(
                    "seed_import",
                    ManagementOperationKind::Mutate,
                    "Bulk-import registrations from a seed file (operator recovery path).",
                ),
                management_operation(
                    "verify",
                    ManagementOperationKind::Query,
                    "Check registry invariants and report inconsistencies without mutating.",
                ),
                management_operation(restore_ops::HERE, ManagementOperationKind::Query, "List the Fonsos and local registry data that replacement-computer restore would remove."),
                management_operation(restore_ops::TAKE_CHECK, ManagementOperationKind::Query, "Check a confirmed joined restore and count the Fonsos that can come back."),
                management_operation(restore_ops::TAKE_ALL, ManagementOperationKind::Mutate, "Take over Fonsos and retire confirmed local Fonsos for a joined restore."),
                management_operation(
                    "rebuild",
                    ManagementOperationKind::Mutate,
                    "Rebuild registry projections by replaying the journal (operator recovery path).",
                ),
                management_operation(
                    "add_root",
                    ManagementOperationKind::Mutate,
                    "After Verify it's you, add a root and approve it if it can be bound.",
                ),
                management_operation(
                    "refresh_root_key",
                    ManagementOperationKind::Mutate,
                    "Fill a registered root's missing repository key, preserving its binding and approval.",
                ),
                management_operation(
                    "rebind_root",
                    ManagementOperationKind::Mutate,
                    "Rebind a replaced or unbound registered checkout, keeping its project id without approving it.",
                ),
                management_operation(
                    "attach_root",
                    ManagementOperationKind::Mutate,
                    "After Verify it's you, attach a local folder to a root key and approve it if it can be bound.",
                ),
                management_operation(
                    "remove_root",
                    ManagementOperationKind::Mutate,
                    "Remove one root from a project, retiring its binding and worker containers.",
                ),
                management_operation(
                    "move_root_to_new_project",
                    ManagementOperationKind::Mutate,
                    "Move one checkout and its repository key into a new unapproved, unplaced project.",
                ),
                management_operation(
                    "attach_derived_parent",
                    ManagementOperationKind::Mutate,
                    "Attach a worker container to a root's current approved binding.",
                ),
                management_operation(
                    "approve_root",
                    ManagementOperationKind::Mutate,
                    "After Verify it's you, approve a root's current binding for autonomous work.",
                ),
                management_operation(
                    "approve_root_confirmed",
                    ManagementOperationKind::Mutate,
                    "After a required Verify it's you, approve a root's current binding for autonomous work when the expected registration epoch matches.",
                ),
                management_operation(
                    "unapprove_root",
                    ManagementOperationKind::Mutate,
                    "Withdraw a root's approval.",
                ),
                management_operation(
                    "approve_project",
                    ManagementOperationKind::Mutate,
                    "After Verify it's you, approve every root of a project if all are identified.",
                ),
                management_operation(
                    "approve_projects",
                    ManagementOperationKind::Mutate,
                    "After one Verify it's you, approve the remaining roots of up to 100 named projects together.",
                ),
                management_operation(
                    "unapprove_project",
                    ManagementOperationKind::Mutate,
                    "Withdraw approval from every root of the project a path belongs to.",
                ),
                management_operation(
                    "trust",
                    ManagementOperationKind::Query,
                    "Show the project a path belongs to and each root's identity and approval.",
                ),
                management_operation(hub_move::ADMIT, ManagementOperationKind::Mutate, "Hold new Fonso moves and archives before changing hubs, and refuse a cross-fleet switch if this computer holds live archives."),
                management_operation(hub_move::CANCEL, ManagementOperationKind::Mutate, "Clear a timed hold as Direct, or abort an uncommitted switch by request key as local reserved:callosum."),
                management_operation(hub_move::COMMITTED, ManagementOperationKind::Mutate, "Record that Callosum has committed a persistent hub switch, and bind its target hub when known; local reserved:callosum only."),
                management_operation(hub_move::STATUS, ManagementOperationKind::Query, "Read the installed hub identity, seeding state and whether new Fonso moves are held."),
                management_operation(hub_membership::METHOD, ManagementOperationKind::Query, "Read verified fleet member keys and removals from this computer's cache without contacting the hub; Direct or reserved:callosum."),
                management_operation(hub_join::REPORT, ManagementOperationKind::Query, "Review how this computer's registry would be added to the selected fleet."),
                management_operation(hub_join::APPLY, ManagementOperationKind::Mutate, "Confirm a reviewed hub join and add this computer's Fonsos and projects to the selected fleet; Direct only."),
                management_operation(hub_reconcile::REPORT, ManagementOperationKind::Query, "Review the split in this computer's installed hub history; Direct only."),
                management_operation(hub_reconcile::APPLY, ManagementOperationKind::Mutate, "Confirm a reviewed split-history reconciliation; Direct only, with operator presence and Connected Devices permission recovery."),
                management_operation(hub_reconcile::STATUS, ManagementOperationKind::Query, "Read durable split-history reconciliation progress and Connected Devices permission recovery status."),
                management_operation(hub_recovery::PUBLISH, ManagementOperationKind::Mutate, "Publish a signed permission recovery record; local reserved:callosum only."),
                management_operation(hub_recovery::READ, ManagementOperationKind::Query, "Read a verified permission recovery page or receipt; local reserved:callosum only."),
                management_operation(hub_recovery::WITNESS, ManagementOperationKind::Query, "Read verified permission recovery witness evidence; local reserved:callosum only."),
                management_operation(hub_join::CANCEL, ManagementOperationKind::Mutate, "Withdraw a confirmed hub join that has not changed anything yet (checkpoint 0) and release the selected fleet's held keys; Direct only, after Verify it's you."),
                management_operation(hub_join::STATUS, ManagementOperationKind::Query, "Read the durable hub join state and the project and Fonso identifiers changed by the join."),
                management_operation(hub_join::HISTORY, ManagementOperationKind::Query, "Read every completed hub join and its project and Fonso identifier changes in join order."),
                management_operation(hub_leave::PREVIEW, ManagementOperationKind::Query, "Read the bound unapplied join and original hub of a standalone computer; local reserved:callosum only."),
                management_operation(hub_leave::PREPARE, ManagementOperationKind::Mutate, "Reserve the unapplied join before returning the bus to the original hub; local reserved:callosum only."),
                management_operation(hub_leave::FINALIZE, ManagementOperationKind::Mutate, "Cancel the reserved unapplied join after verifying the bus serves the original hub; local reserved:callosum only."),
                management_operation(hub_leave::ABORT, ManagementOperationKind::Mutate, "Abort a return to the original hub by request key; local reserved:callosum only."),
                management_operation(retired_chats::METHOD, ManagementOperationKind::Query, agent_operation_description(retired_chats::METHOD)),
            ].into_iter().chain(agent_reads::READ_METHODS.iter().map(|method| {
                management_operation(method, ManagementOperationKind::Query, agent_operation_description(method))
            })).chain(mail_assignments::OPERATIONS.iter().map(|&(method, write, description)| {
                let kind = if write { ManagementOperationKind::Mutate } else { ManagementOperationKind::Query };
                management_operation(method, kind, description)
            })).chain(agent_ops::MUTATING_METHODS.iter().map(|method| {
                management_operation(method, ManagementOperationKind::Mutate, agent_operation_description(method))
            })).chain(sessions::READ_METHODS.iter().map(|method| {
                management_operation(method, ManagementOperationKind::Query, agent_operation_description(method))
            })).chain([sessions::REGISTER_SESSION, sessions::END_SESSION, sessions::SET_SESSION_NETWORK, sessions::SET_DATA_REFS].into_iter().map(|method| {
                management_operation(method, ManagementOperationKind::Mutate, agent_operation_description(method))
            })).chain([
                (watches::IDENTITY, "Watch process-local fleet identity changes until cancelled or drained."),
                (watches::WHERE, "Watch process-local Fonso whereabouts changes until cancelled or drained."),
                (watches::ARCHIVE, "Watch the current archive state and subsequent changes until done or failed. Fast transitions such as cancelling can be coalesced."),
                (watches::RESTORE, "Watch the current restore state and subsequent changes until done or failed. Fast transitions such as cancelling can be coalesced."),
                (watches::CATALOG, "Watch pinned catalog status and freshness changes until cancelled or drained."),
                (watches::CATALOG_INSTALLED, "Watch for changes to the installed catalog inventory on this computer."),
                (watches::PROJECT_COMPUTERS, "Watch for changes that may affect the computers listed for projects and workspaces, until cancelled or drained."),
                (watches::SESSIONS, "Watch a Fonso's session binding changes, including runner moves, until cancelled or drained."),
                (current_sessions::WATCH, "Watch for changes to this computer's list of current Fonso chats."),
                (role_leases::WATCH, "Watch the local acting window for a role and become a candidate while the watch remains open."),
            ].into_iter().map(|(method, description)| {
                management_operation(method, ManagementOperationKind::Query, description)
            })).chain([claims::WHERE, claims::WHERE_MANY, claims::WAITING_FOR].into_iter().map(|method| {
                management_operation(method, ManagementOperationKind::Query, agent_operation_description(method))
            })).chain(std::iter::once(claims::REFRESH).map(|method| {
                management_operation(method, ManagementOperationKind::Mutate, agent_operation_description(method))
            })).chain(std::iter::once(roles::READ).map(|method| {
                management_operation(method, ManagementOperationKind::Query, "Read a cached role claim without waiting for the hub or engram.")
            })).chain(std::iter::once(roles::FENCE).map(|method| {
                management_operation(method, ManagementOperationKind::Query, "Read the role fence: record subject and the hub KV revision or legacy engram version.")
            })).chain([
                (role_leases::ACK, "Acknowledge a role lease notice on its watch route."),
                (role_leases::RELEASE, "Release a role on its watch route after stopping work."),
                (role_leases::YIELD, "Yield a role to its preferred computer after finishing the current act."),
            ].into_iter().map(|(method, description)| {
                management_operation(method, ManagementOperationKind::Mutate, description)
            })).chain(std::iter::once(roles::TAKE).map(|method| {
                management_operation(method, ManagementOperationKind::Mutate, "Take a role from Direct after Verify it's you, with an idempotent request id.")
            })).chain(std::iter::once(hub_residence::TAKE).map(|method| {
                management_operation(method, ManagementOperationKind::Mutate, "Take a Fonso held on a removed computer, from Direct after Verify it's you.")
            })).chain([move_admission::MOVE, archive_ops::ARCHIVE, archive_ops::RESTORE, archive_ops::ARCHIVE_CANCEL, archive_ops::RESTORE_CANCEL].into_iter().map(|method| {
                management_operation(method, ManagementOperationKind::Mutate, agent_operation_description(method))
            })).chain(move_ops::READS.iter().chain([&archive_targets::METHOD, &archive_ops::ARCHIVES, &archive_ops::ARCHIVE_STATUS, &archive_ops::RESTORE_STATUS]).map(|method| {
                management_operation(method, ManagementOperationKind::Query, agent_operation_description(method))
            })).chain(move_ops::WRITES.iter().map(|method| {
                management_operation(method, ManagementOperationKind::Mutate, agent_operation_description(method))
            })).collect(),
            config_schema: json!({"type": "object"}),
            observability: Vec::new(),
            identity_scope: Vec::new(),
            // Registry ops use short SQLite locks. Change-feed waits suspend
            // their task outside that lock and are capped by the module.
            concurrency: Concurrency::ModuleManaged,
        }, tool_provider::provider_role(), participant_discovery::provider_role()])
    .role_declarations(std::collections::BTreeMap::from([(
        "peer-sharing/v1".to_owned(),
        serde_json::Map::from_iter([("shares".to_owned(), json!([{
            "id": "hub-move",
            "label": "Check this computer during a hub move",
            "operations": [hub_move::STATUS],
            "peer_classes": ["computer"],
        }]))]),
    )]))
    // Entorhinal serves requests but emits no autonomous self-signals.
    .self_signals(None)
    // Which source commit and wire version this binary is, so `ck provenance
    // entorhinal` can answer. At HELLO the SDK adds where this process got its
    // launch nonce: from the pipe the daemon hands over on a file descriptor,
    // or from the SUBC_LAUNCH_NONCE environment variable. The daemon will stop
    // setting that variable only once every module reports the pipe, so a
    // module that declares no provenance holds that step up.
    .provenance(declared_provenance())
    // The capabilities other modules declare `required` when they cannot work
    // without project or agent identity. The daemon holds a module not-ready while a
    // capability it requires has no registered provider, so this name is what
    // makes that dependency enforceable. Breaking changes to either identity
    // surface require a new capability version.
    .capabilities(Some(CapabilityDeclarations {
        provides: vec![PROJECT_IDENTITY_CAPABILITY.to_owned(), "project-relocate-root/v1".to_owned(), "agent-identity/v1".to_owned(),
            "doctor/v1".to_owned(),
            // Route admission trusts the daemon's session metadata, not a caller-supplied project.
            BIND_NO_PROJECT_CAPABILITY.to_owned(),
            subc_protocol::scope::SCOPE_FEDERATED_CAPABILITY.to_owned(),
            permissions::CAPABILITY.to_owned(),
            grant_revokes::CAPABILITY.to_owned(),
            cortexkit_role_tool_provider::PROVIDES.to_owned(),
            cortexkit_role_agent_data::PROVIDES.to_owned(),
            cortexkit_role_tool_provider::CALL_MODES_CAPABILITY.to_owned(),
            // `agent.register_session` accepts `role`. An older entorhinal
            // refuses the unknown field, so callers send it only while the
            // live provider declares this.
            sessions::SESSION_ROLE_CAPABILITY.to_owned(),
            sessions::SESSION_REGISTRATION_REVISION_CAPABILITY.to_owned(),
            current_sessions::CAPABILITY.to_owned(),
            // `catalog.review_prepare` and `catalog.review_get` accept `accepts: ["picks.packages"]`.
            "catalog-review-picks-packages/v1".to_owned(),
            // They also accept `picks.grant`, `catalog.review_picked_grants` is
            // served, and the apply operations take `grant_containers`.
            "catalog-review-picks-grant/v1".to_owned(),
            // These flow template features extend `flow.growth_text` in catalog reviews.
            "catalog-review-flow-template-text/v1".to_owned(),
            "catalog-review-flow-template-words/v1".to_owned(),
            // `agent.set_github_identity` accepts `replace_app_id` and `expected_app_id`.
            "agent-github-identity-cas/v1".to_owned(),
            // `approve_workspace_root_confirmed` accepts `expected_root`.
            "workspace-expected-root/v1".to_owned(),
            sessions::DATA_REFS_CAPABILITY.to_owned(),
            "hub-move-callosum/v1".to_owned(),
            "hub-admit-target/v1".to_owned(),
            "hub-admit-member/v1".to_owned(),
            "hub-leave/v1".to_owned(),
            mail_assignments::CAPABILITY.to_owned(),
            mail_assignments::PHONE_CAPABILITY.to_owned(),
            subc_protocol::peer::OPERATOR_APP_CAPABILITY.to_owned(),
            subc_protocol::peer::CALLER_ATTESTATION_CAPABILITY.to_owned(),
        ],
        // A `requires` entry would refuse every route to entorhinal while engram
        // is down. Queries still work without it, including archive targets
        // (which omit protection advice then).
        requires: Vec::new(),
        must_never_reach: Vec::new(),
    }))
    // The daemon may confirm folder approvals, routine edits, and target installs
    // without prompting on a route from a trusted Alfonso Desktop build.
    .confirm_operations(Some(
        FOLDER_CONFIRM_OPERATIONS
            .iter()
            .copied()
            .chain(["set_workspace_root", catalog_install_target::SET])
            .chain(ROUTINE_CONFIRM_OPERATIONS.iter().copied())
            .map(str::to_owned)
            .collect(),
    ))
    // Watch queries hold their route open and stream changes until
    // cancelled or drained. Declaring them as watches lets the daemon and its
    // clients subscribe to them instead of treating them as one-shot queries.
    .operation_delivery(BTreeMap::from([
        (watches::IDENTITY.to_owned(), OperationDelivery::WATCH),
        (watches::WHERE.to_owned(), OperationDelivery::WATCH),
        (watches::ARCHIVE.to_owned(), OperationDelivery::WATCH),
        (watches::RESTORE.to_owned(), OperationDelivery::WATCH),
        (watches::CATALOG.to_owned(), OperationDelivery::WATCH),
        (watches::CATALOG_INSTALLED.to_owned(), OperationDelivery::WATCH),
        (watches::PROJECT_COMPUTERS.to_owned(), OperationDelivery::WATCH),
        (project_folder::WATCH.to_owned(), OperationDelivery::WATCH),
        (watches::SESSIONS.to_owned(), OperationDelivery::WATCH),
        (current_sessions::WATCH.to_owned(), OperationDelivery::WATCH),
        (role_leases::WATCH.to_owned(), OperationDelivery::WATCH),
        (mail_assignments::WATCH.to_owned(), OperationDelivery::WATCH),
    ]))
    .build()
}

/// The schema entorhinal declares to the daemon and uses to validate settings values.
fn entorhinal_settings_schema() -> Value {
    json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "title": "Fonsos and Projects",
        "properties": {
            "agent_requests": {
                "type": "string",
                "title": "Fonso requests",
                "description": "Choose whether a Fonso creating a workspace, registering a project folder or installing a package asks with the computer's check, asks with an option to always allow, or proceeds without asking.",
                "enum": agent_requests::VALUES,
                "default": agent_requests::DEFAULT_VALUE,
                "x-ck-apply": "live",
                "x-ck-layers": ["user"],
                "x-ck-bound": "lower_only",
                "x-ck-ordering": agent_requests::VALUES,
                "x-ck-safety": {
                    "open": {
                        "value": "no_question",
                        "line": "Fonsos' project and package requests go ahead without asking",
                    },
                    "balanced": {
                        "value": "ask_allow_always",
                        "line": "Fonsos' project and package requests ask you, with Always allow",
                    },
                    "careful": {
                        "value": "ask_allow_always",
                        "line": "Fonsos' project and package requests ask you, with Always allow",
                    },
                    "locked": {
                        "value": "ask_with_check",
                        "line": "Fonsos' project and package requests ask you with the computer's check",
                    },
                },
            }
        },
        "unevaluatedProperties": false,
    })
}

/// The user settings file named in the declaration:
/// `<config home>/cortexkit/entorhinal.jsonc`. Entorhinal never opens this
/// file, which is normally absent. The daemon refuses any path outside the
/// user config directory with `path_invalid`, so this mirrors the daemon's
/// own resolution: `$XDG_CONFIG_HOME` on Unix when set, else `~/.config`;
/// `%APPDATA%` on Windows.
fn entorhinal_user_file() -> String {
    config_home()
        .join("cortexkit")
        .join("entorhinal.jsonc")
        .to_string_lossy()
        .into_owned()
}

/// The user config directory the daemon validates the declared user file
/// against. Empty variables count as unset, matching the XDG rule that the
/// base directory must be absolute: a relative or empty value falls back to
/// the home-based default rather than declaring a path the daemon refuses.
fn config_home() -> PathBuf {
    #[cfg(windows)]
    {
        std::env::var_os("APPDATA")
            .filter(|dir| !dir.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("."))
    }
    #[cfg(not(windows))]
    {
        std::env::var_os("XDG_CONFIG_HOME")
            .filter(|dir| !dir.is_empty() && Path::new(dir).is_absolute())
            .map(PathBuf::from)
            .or_else(|| {
                std::env::var_os("HOME")
                    .filter(|home| !home.is_empty())
                    .map(|home| PathBuf::from(home).join(".config"))
            })
            .unwrap_or_else(|| PathBuf::from(".config"))
    }
}

/// Build facts embedded by `build.rs`. Debug builds intentionally omit a git
/// stamp and explain that provenance is stamped only for release builds. A
/// revision from a dirty release tree is declined with a reason, while a source
/// tarball reports that Git is unavailable.
fn declared_provenance() -> Option<ManifestProvenance> {
    if option_env!("ENTORHINAL_BUILD_PROFILE").is_none()
        && option_env!("ENTORHINAL_BUILD_REV").is_none()
    {
        return Some(
            ManifestProvenance::new()
                .with_build_git_sha_absence_reason(Some(
                    BuildGitShaAbsenceReason::ForwardCompatibleUnknown(
                        "provenance_stamped_only_in_release_builds".to_string(),
                    ),
                ))
                .with_wire_crate_version(Some(
                    subc_protocol::SUBC_PROTOCOL_CRATE_VERSION.to_string(),
                )),
        );
    }

    let source = match (
        option_env!("ENTORHINAL_BUILD_REV"),
        option_env!("ENTORHINAL_BUILD_TREE"),
    ) {
        (Some(revision), Some(tree)) => BuildGitShaSource::Git {
            revision,
            tree_state: if tree == "clean" {
                GitTreeState::Clean
            } else {
                GitTreeState::Dirty
            },
        },
        _ => BuildGitShaSource::NoGitDir,
    };
    // `build.rs` only emits a full 40-character hex revision, so a form error
    // here would be a build-script bug. Declaring nothing is then better than
    // refusing to start the registry every other module depends on.
    build_provenance_from_source(source, None, None).ok()
}

/// What each agent operation does, as the daemon's catalog shows it to callers.
/// The agent methods are listed in `agent_reads` and `agent_ops`; a method
/// missing here fails the manifest test rather than shipping undescribed.
fn agent_operation_description(method: &str) -> &'static str {
    match method {
        "agent.preview_repair_workspaces" => "Preview stored Fonso workspaces and name claims that the operator correction would change, including any refusal.",
        "agent.preview_avatar_manifest" => "Validate owner-minted avatar manifest entries and preview each Fonso's avatar change or seed-only skip without writing.",
        "agent.apply_avatar_manifest" => "Apply an owner-minted avatar manifest with resumable per-Fonso writes, seed-only unless replace is set. Direct only, with one Verify it's you for the batch.",
        "agent.repair_workspaces" => "Clear stored project-Fonso workspaces and align live name claims with project placement. Direct only, after cutover and after Verify it's you.",
        "agent.resolve" => "Look up one Fonso by id, including retired and merged Fonsos.",
        "agent.resolve_name" => "Find a Fonso by name within a workspace or the global namespace.",
        "agent.list" => "List Fonsos, filtered by role, project or workspace and paged by Fonso id.",
        "agent.peer_roster" => "List a workspace's live heads: its workspace head and the heads of its projects.",
        "agent.avatar_read" => "Read the avatars of up to 64 Fonsos.",
        "agent.github_identity" => "Read the GitHub identity bound to a Fonso; it names credentials and holds none.",
        "agent.fleet_identity" => "List live Fonsos with their project and workspace placement for the fleet view.",
        "agent.snapshot" => "Read every Fonso and name claim at one generation, to seed a copy.",
        "agent.changes" => "Read identity changes after a cursor, optionally waiting up to 25 s for the next one.",
        "agent.create" => "Create a Fonso. The executive and trusted Alfonso Desktop skip Verify it's you; the terminal and Fonso shells ask for it.",
        "agent.rename" => "Rename a Fonso. The executive and trusted Alfonso Desktop skip Verify it's you; the terminal and Fonso shells ask for it.",
        "agent.update_tag" => "Change a Fonso's tag. The executive and trusted Alfonso Desktop skip Verify it's you; the terminal and Fonso shells ask for it.",
        "agent.set_labels" => "Replace a Fonso's labels. The executive and trusted Alfonso Desktop skip Verify it's you; the terminal and Fonso shells ask for it.",
        "agent.set_avatar" => "Set a Fonso's avatar. The executive and trusted Alfonso Desktop skip Verify it's you; the terminal and Fonso shells ask for it.",
        "agent.set_github_identity" => "Bind or clear a Fonso's GitHub identity from the executive. The Credential Vault can bind a GitHub App to a live Fonso, and can replace or clear one when it names the App it expects.",
        "agent.set_supervisor" => "Set or clear a head's workspace supervisor. Direct callers must pass Verify it's you.",
        "agent.dispose" => "Retire a Fonso; its id stays reserved. Executive, or Direct after Verify it's you.",
        "agent.dispose_many" => "Retire up to 50 Fonsos with one Verify it's you. Direct only. Already retired or merged Fonsos are reported without writing; live Fonsos write separate agent.dispose entries.",
        "agent.merge" => "Merge one Fonso into another and retire the source. Accepted only from the executive.",
        "agent.import" => "Import the executive's Fonso registry once, at cutover. Accepted only from the executive.",
        "agent.register_session" => "Bind a Fonso's session reference to its host session, optionally recording whether its Fonso can reach the network (yes, no or unknown). Accepted only from the provider of agent-orchestrator/v1 or agent-host/v1.",
        "agent.set_session_network" => "Record whether a host session's Fonso can reach the network (yes, no or unknown), stamped at commit; the current value again writes nothing. Accepted only from the provider of agent-orchestrator/v1.",
        "agent.set_data_refs" => "Replace the references to a Fonso's data that no session runs, such as sealed parts of older messages; the same set again writes nothing. Moves and archives carry them. Refused unless this computer holds the Fonso. Accepted only from the provider of agent-orchestrator/v1.",
        "agent.end_session" => "Mark a host session's binding ended, idempotently; an unknown session answers found: false. Accepted only from the provider of agent-orchestrator/v1.",
        "agent.sessions" => "List a Fonso's session bindings newest first, with runner, end time, liveness and current network access, paged by an opaque cursor.",
        current_sessions::QUERY => "List the newest registered head chat for each Fonso on this computer, paged by Fonso id.",
        retired_chats::METHOD => "List this computer's chats of Fonsos retired directly or through a merge chain, for Magic Context to delete; reserved:magic-context only.",
        "agent.session_for_runner" => "Resolve a runner and session id to its Fonso binding, harness, project root and network access history. Sessions registered without a runner are not found; look those up with agent.for_session.",
        "agent.session_residence" => "Read whether this machine holds a runner's session Fonso from one local cache snapshot.",
        "agent.session_for_harness" => "Resolve a harness and session id to its Fonso binding, recorded runner, project root and network access history, including sessions registered without a runner.",
        "agent.for_session" => "Find the Fonso and session reference bound to a host session.",
        "agent.session_for_ref" => "Resolve a session reference to its registered Fonso, host session and project root.",
        "agent.session_liveness" => "Answer active, gone or unknown for up to 256 session references, in request order.",
        "agent.where" => "Answer a Fonso's cached claim, including whether it is known and which device holds it.",
        "agent.where_many" => "Answer cached claims for up to 64 Fonsos in request order, omitting unknown ids.",
        "agent.waiting_for" => "Check whether the calling participant's move data for a Fonso is waiting on this computer.",
        "node.self" => "Read this machine's identity-log author, member name and sharing state.",
        "agent.refresh_claims" => "Refresh live Fonsos' claim records from engram without waiting for the shared-log writer.",
        "agent.move" => "Admit an idle Fonso move to a named member, from Direct or a paired desktop or phone after Verify it's you, an orchestrator relay or enabled lid-close moves.",
        archive_ops::ARCHIVE => "Admit an archive from Direct after Verify it's you or an orchestrator relay, waiting for a running turn to end.",
        archive_ops::RESTORE => "Restore an archived Fonso from Direct after Verify it's you or an orchestrator relay.",
        archive_ops::ARCHIVES => "Read open local archive and restore cuts followed by the last 32 finished ones.",
        archive_ops::ARCHIVE_STATUS => "Read the current state of a local archive cut.",
        archive_ops::RESTORE_STATUS => "Read the current state of a local restore cut.",
        archive_ops::ARCHIVE_CANCEL => "Cancel a local archive before its residence swap starts, without Verify it's you.",
        archive_ops::RESTORE_CANCEL => "Cancel a local restore before its residence swap starts, without Verify it's you.",
        "agent.move_status" => "Read a local move checkpoint, holds, warnings and diagnostics without calling a participant or engram.",
        "agent.move_refs" => "Read the frozen session references carried by a local move, excluding synthetic participant references.",
        "agent.moves" => "Read open local moves followed by the last 32 finished moves, including warnings and diagnostics.",
        archive_targets::METHOD => "List each fleet computer, judged from cached participant records only, with whether it can take back a Fonso held here or archived by this computer, and why not.",
        "agent.move_abort" => "Request move cleanup before the irreversible boundary; Direct or a paired desktop or phone passes Verify it's you, or the orchestrator relays. Only Direct can retry a stuck abort.",
        "agent.set_lid_close_moves" => "Enable or disable engram's lid-close moves on this machine, from Direct after Verify it's you.",
        "member.set_name" => "Set this identity-log member's display name (Direct only).",
        _ => "",
    }
}

fn management_operation(
    name: &str,
    kind: ManagementOperationKind,
    description: &str,
) -> ManagementOperation {
    ManagementOperation {
        name: name.to_string(),
        kind,
        description: Some(description.to_string()),
    }
}

#[cfg(test)]
fn install_store(
    store: &Mutex<Option<RegistryStore>>,
    health: &HealthGauges,
    catalog_sql: &Arc<move_driver::SqlOperations>,
    outcome: Result<RegistryStore, String>,
) {
    install_store_with_time(
        store,
        health,
        catalog_sql,
        outcome.map_err(Into::into),
        Instant::now(),
        Instant::now,
    );
}

/// Publishes an open outcome into the shared store slot and the health gauges.
fn install_store_with_time(
    store: &Mutex<Option<RegistryStore>>,
    health: &HealthGauges,
    catalog_sql: &Arc<move_driver::SqlOperations>,
    outcome: Result<RegistryStore, store_open::OpenFailure>,
    module_started_at: Instant,
    now: impl Fn() -> Instant,
) {
    let outcome = outcome.inspect(|opened| {
        let path = opened.store_folder().join("engram-catalog.json");
        if let Err(error) = write_engram_catalog(&path) {
            tracing::warn!(
                target: "store",
                path = %path.display(),
                error = %error,
                "writing engram backup catalog"
            );
        }
        // No join preview or key fetch runs before the store is installed, so
        // every scratch copy left in the store folder is from a process that
        // stopped before removing it.
        hub_identity_log::remove_leftover_scratch(opened.store_folder());
    });
    let mut guard = store
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let outcome = outcome.and_then(|opened| {
        health.origin.check(&opened)?;
        Ok(opened)
    });
    match outcome {
        Ok(opened) => {
            health.replacement.set(
                if opened.is_foreign() {
                    None
                } else {
                    opened.active_replacement()
                }
                .as_ref(),
            );
            enable::refresh(health, &opened);
            if opened.hub_log_base().is_ok_and(|base| base.is_some()) {
                health.hub_membership.store(1, Ordering::Release);
            }
            health
                .generation
                .store(opened.generation().unwrap_or(0), Ordering::Relaxed);
            if !health.ready_recorded.load(Ordering::Relaxed) {
                health.ready_after_ms.store(
                    now()
                        .saturating_duration_since(module_started_at)
                        .as_millis()
                        .min(u64::MAX as u128) as u64,
                    Ordering::Relaxed,
                );
                health.ready_recorded.store(true, Ordering::Release);
            }
            health.store_refusal.attach(&opened);
            health.store_failed.store(false, Ordering::Relaxed);
            health.catalog.refresh_default_install_failures(&opened);
            if !opened.is_foreign() {
                // Older builds could leave a finished install review in the
                // single pending slot, which refuses every later review.
                match opened.catalog_clear_active_pending_proof() {
                    Ok(true) => tracing::info!(
                        target: "store",
                        "cleared a pending install review whose package is already active"
                    ),
                    Ok(false) => {}
                    Err(error) => tracing::warn!(
                        target: "store",
                        error = %error,
                        "checking for a finished pending install review"
                    ),
                }
            }
            *guard = Some(opened);
            health.store_ready.store(true, Ordering::Release);
            if let Some(opened) = guard.as_ref() {
                if !opened.is_foreign() {
                    catalog_builtin::start(
                        opened.clone(),
                        catalog_sql,
                        health.catalog.builtin_root_unavailable.clone(),
                    );
                    catalog_seed::start(opened.clone(), catalog_sql);
                }
            }
        }
        Err(error) => {
            if let Some(refusal) = &error.refusal {
                tracing::error!(target: "store", code = %refusal.code, "{}", error.log);
            } else {
                tracing::error!(target: "store", "{}", error.log);
            }
            health.store_refusal.publish(error.refusal);
            health.catalog.set_default_install_failures(Vec::new());
            health
                .store_ready
                .store(health.store_refusal.damaged(), Ordering::Relaxed);
            health.store_failed.store(true, Ordering::Relaxed);
            *guard = None;
        }
    }
}

/// Engram's catalog reader validates accepted backup entries, so it owns this schema.
#[derive(Serialize)]
struct EngramCatalog {
    schema_version: u8,
    module_id: &'static str,
    entries: Vec<EngramCatalogEntry>,
}

#[derive(Serialize)]
struct EngramCatalogEntry {
    entry_id: &'static str,
    class: &'static str,
    mechanism: &'static str,
    path: &'static str,
    writer_interaction: &'static str,
}

fn engram_catalog() -> EngramCatalog {
    EngramCatalog {
        schema_version: 1,
        module_id: "entorhinal",
        entries: vec![EngramCatalogEntry {
            entry_id: "entorhinal/store",
            class: "portable",
            // Only a few percent of the pages change in a day, so a page copy
            // uploads far less than the whole file. It needs WAL, which
            // opening the store already requires.
            mechanism: "page-db",
            path: "store.db",
            writer_interaction: "read-transaction-live",
        }],
    }
}

fn write_engram_catalog(path: &Path) -> std::io::Result<()> {
    use std::io::Write;

    static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);

    let mut bytes =
        serde_json::to_vec_pretty(&engram_catalog()).expect("engram catalog serializes");
    bytes.push(b'\n');

    match std::fs::read(path) {
        Ok(existing) if existing == bytes => return Ok(()),
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }

    let folder = path.parent().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "engram catalog path has no parent directory",
        )
    })?;
    let (temp, mut file) = loop {
        let temp = folder.join(format!(
            ".engram-catalog-{}-{}.tmp",
            std::process::id(),
            NEXT_TEMP.fetch_add(1, Ordering::Relaxed)
        ));
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        match options.open(&temp) {
            Ok(file) => break (temp, file),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    };

    let result = (|| {
        file.write_all(&bytes)?;
        file.sync_all()?;
        std::fs::rename(&temp, path)
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(temp);
    }
    result
}

/// Retries the open with doubling delays while the only obstacle is a lease
/// a predecessor still holds. Any other error, and a hold that outlasts the
/// budget, end the retry with that error. The budget is supplied by the handler
/// so tests can exercise expiry without waiting for the production interval.
async fn retry_open_while_lease_held(
    descriptor: &StorageDescriptor,
    retry_budget: Duration,
) -> Result<RegistryStore, store_open::OpenFailure> {
    let started = Instant::now();
    let mut delay = LEASE_HELD_RETRY_FIRST_DELAY;
    loop {
        tokio::time::sleep(delay).await;
        match RegistryStore::open(descriptor) {
            Err(error) if error.is_lease_held() && started.elapsed() < retry_budget => {
                delay = (delay * 2).min(LEASE_HELD_RETRY_MAX_DELAY);
            }
            outcome => {
                return outcome.map_err(|error| {
                    store_open::OpenFailure::from_open(
                        &format!(
                            "opening projects storage after {:.1}s",
                            started.elapsed().as_secs_f64()
                        ),
                        error,
                    )
                })
            }
        }
    }
}

fn unix_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use entorhinal_core::RegisterRequest;

    #[tokio::test]
    async fn request_latency_records_operation_counts_and_thresholds() {
        let mut handler = ProjectsHandler::new().unwrap();
        let ticks = Arc::new(Mutex::new(std::collections::VecDeque::from([
            0, 500_001, 1_000_000, 1_500_000, 2_000_000, 5_000_001, 9_000_000, 9_010_000,
        ])));
        let clock_ticks = Arc::clone(&ticks);
        handler.request_clock = Arc::new(move || {
            clock_ticks
                .lock()
                .unwrap()
                .pop_front()
                .expect("request clock has a start and finish tick for every request")
        });

        handler.handle_request(
            br#"{"method":"resolve","params":{"canonicalRoot":"/tmp/latency-root"}}"#,
            (770, 1),
        );
        handler.handle_request(
            br#"{"method":"resolve_project_id","params":{"projectId":"project-test"}}"#,
            (770, 1),
        );
        handler.handle_request(br#"{"method":"agent.resolve","params":{}}"#, (770, 1));
        handler.handle_request(b"not json", (770, 1));

        let metrics = handler.health().await.metrics.unwrap();
        assert_eq!(metrics["latency"]["resolve"]["count"], 1);
        assert_eq!(metrics["latency"]["resolve"]["totalUs"], 500_001);
        assert_eq!(metrics["latency"]["resolve"]["maxUs"], 500_001);
        assert_eq!(metrics["latency"]["resolve"]["over500ms"], 1);
        assert_eq!(metrics["latency"]["resolve"]["over3s"], 0);
        assert_eq!(metrics["latency"]["resolve_project_id"]["count"], 1);
        assert_eq!(metrics["latency"]["resolve_project_id"]["over500ms"], 0);
        assert_eq!(metrics["latency"]["enumerate"]["count"], 0);
        assert_eq!(metrics["latency"]["agent.resolve"]["count"], 1);
        assert_eq!(metrics["latency"]["agent.resolve"]["totalUs"], 3_000_001);
        assert_eq!(metrics["latency"]["agent.resolve"]["maxUs"], 3_000_001);
        assert_eq!(metrics["latency"]["agent.resolve"]["over500ms"], 1);
        assert_eq!(metrics["latency"]["agent.resolve"]["over3s"], 1);
        assert_eq!(metrics["latency"]["other"]["count"], 1);
        assert_eq!(
            metrics["latency"]["otherTop"],
            json!([{"method": "_other", "count": 1, "totalUs": 10_000}])
        );
    }

    #[tokio::test]
    async fn other_top_latency_ranks_other_methods_and_excludes_dedicated_buckets() {
        let mut handler = ProjectsHandler::new().unwrap();
        let calls: [(&str, usize); 10] = [
            ("zeta.list", 5),
            ("alpha.list", 4),
            ("gamma.list", 3),
            ("beta.list", 3),
            ("delta.list", 2),
            ("epsilon.list", 1),
            ("resolve", 1),
            ("enumerate", 1),
            ("agent.resolve", 1),
            ("resolve_project_id", 1),
        ];
        let total_requests: usize = calls.iter().map(|(_, count)| count).sum();
        let mut schedule = Vec::with_capacity(total_requests * 2);
        for i in 0..total_requests {
            let start = (i as u64) * 2_000;
            schedule.push(start);
            schedule.push(start + 1_000);
        }
        let ticks = Arc::new(Mutex::new(std::collections::VecDeque::from(schedule)));
        let clock_ticks = Arc::clone(&ticks);
        handler.request_clock = Arc::new(move || {
            clock_ticks
                .lock()
                .unwrap()
                .pop_front()
                .expect("request clock has a start and finish tick for every request")
        });

        for (method, count) in calls {
            let body = serde_json::to_vec(&json!({"method": method, "params": {}})).unwrap();
            for _ in 0..count {
                handler.handle_request(&body, (770, 1));
            }
        }

        let metrics = handler.health().await.metrics.unwrap();
        assert_eq!(metrics["latency"]["other"]["count"], 18);
        assert_eq!(metrics["latency"]["resolve"]["count"], 1);
        assert_eq!(metrics["latency"]["enumerate"]["count"], 1);
        assert_eq!(metrics["latency"]["agent.resolve"]["count"], 1);
        assert_eq!(metrics["latency"]["resolve_project_id"]["count"], 1);
        // Top 5 by count descending, ties broken by method ascending; epsilon.list
        // (6th, count 1) and the dedicated buckets are omitted.
        assert_eq!(
            metrics["latency"]["otherTop"],
            json!([
                {"method": "zeta.list", "count": 5, "totalUs": 5_000},
                {"method": "alpha.list", "count": 4, "totalUs": 4_000},
                {"method": "beta.list", "count": 3, "totalUs": 3_000},
                {"method": "gamma.list", "count": 3, "totalUs": 3_000},
                {"method": "delta.list", "count": 2, "totalUs": 2_000},
            ])
        );
    }

    #[test]
    fn other_top_latency_caps_tracked_methods_and_folds_overflow() {
        let latency = RequestLatency::default();
        assert_eq!(latency.report()["otherTop"], json!([]));

        for operation in [
            RequestOperation::Resolve,
            RequestOperation::ResolveProjectId,
            RequestOperation::Enumerate,
            RequestOperation::AgentResolve,
        ] {
            latency.record(operation, Some("resolve"), 1_000);
        }
        assert_eq!(latency.report()["otherTop"], json!([]));

        for i in 0..100 {
            latency.record(
                RequestOperation::Other,
                Some(&format!("method.{i:03}")),
                1_000,
            );
        }
        for _ in 0..7 {
            latency.record(RequestOperation::Other, None, 2_000);
        }
        // Once full, methods already in the table keep their own entry.
        latency.record(RequestOperation::Other, Some("method.000"), 1_000);

        {
            let methods = latency.other_methods.lock().unwrap();
            assert_eq!(methods.len(), OTHER_METHOD_CAP + 1);
            assert_eq!(
                methods
                    .keys()
                    .filter(|key| key.as_str() != OTHER_OVERFLOW_METHOD)
                    .count(),
                OTHER_METHOD_CAP
            );
            assert_eq!(methods.get("method.000"), Some(&(2, 2_000)));
            // 36 overflow method names plus 7 unloggable requests.
            assert_eq!(methods.get(OTHER_OVERFLOW_METHOD), Some(&(43, 50_000)));
        }
        assert_eq!(latency.other.count.load(Ordering::Relaxed), 108);
        let report = latency.report();
        assert_eq!(
            report["otherTop"][0],
            json!({"method": "_other", "count": 43, "totalUs": 50_000})
        );
        assert_eq!(
            report["otherTop"].as_array().unwrap().len(),
            OTHER_TOP_LIMIT
        );
    }

    /// Collects the fields of each warning on the `fleet` target as one line.
    struct FleetWarnings(Arc<Mutex<Vec<String>>>);
    impl tracing::Subscriber for FleetWarnings {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            struct Fields(String);
            impl tracing::field::Visit for Fields {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    self.0.push_str(&format!("{}={value:?};", field.name()));
                }
            }
            if event.metadata().target() == "fleet"
                && *event.metadata().level() == tracing::Level::WARN
            {
                let mut fields = Fields(String::new());
                event.record(&mut fields);
                self.0.lock().unwrap().push(fields.0);
            }
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    #[tokio::test]
    async fn slow_request_warning_names_the_method_and_skips_change_feed_long_polls() {
        let mut handler = ProjectsHandler::new().unwrap();
        // A start and a finish tick for each request below, in order.
        let ticks = Arc::new(Mutex::new(std::collections::VecDeque::from([
            0,
            25_002_000,
            0,
            25_002_000,
            0,
            256_000_000,
            0,
            600_000,
            0,
            700_000,
            0,
            800_000,
        ])));
        let clock_ticks = Arc::clone(&ticks);
        handler.request_clock = Arc::new(move || {
            clock_ticks
                .lock()
                .unwrap()
                .pop_front()
                .expect("request clock has a start and finish tick for every request")
        });
        let warnings = Arc::new(Mutex::new(Vec::new()));
        let _subscriber = tracing::subscriber::set_default(FleetWarnings(warnings.clone()));

        // Two long-polls: one relying on the default wait, one asking for it.
        handler.handle_request(
            br#"{"method":"agent.changes","params":{"incarnation":"i","cursor":0}}"#,
            (770, 1),
        );
        handler.handle_request(
            br#"{"method":"agent.changes","params":{"incarnation":"i","cursor":0,"wait":true}}"#,
            (770, 1),
        );
        // A watch is held open by its subscriber; its duration is no latency.
        handler.handle_request(br#"{"method":"agent.where_watch","params":{}}"#, (770, 1));
        // A change-feed scan that does not wait is an ordinary request.
        handler.handle_request(
            br#"{"method":"agent.changes","params":{"incarnation":"i","cursor":0,"wait":false}}"#,
            (770, 1),
        );
        handler.handle_request(br#"{"method":"agent.list","params":{}}"#, (770, 1));
        handler.handle_request(b"not json", (770, 1));

        let warnings = warnings.lock().unwrap().clone();
        assert_eq!(warnings.len(), 3, "{warnings:?}");
        assert!(warnings[0].contains("op=\"agent.changes\""), "{warnings:?}");
        assert!(warnings[0].contains("elapsed_ms=600.0"), "{warnings:?}");
        assert!(warnings[1].contains("op=\"agent.list\""), "{warnings:?}");
        assert!(warnings[2].contains("op=\"other\""), "{warnings:?}");
        assert!(ticks.lock().unwrap().is_empty());
        let metrics = handler.health().await.metrics.unwrap();
        assert_eq!(metrics["latency"]["other"]["count"], 3);
        assert_eq!(metrics["latency"]["other"]["maxUs"], 800_000);
    }

    #[test]
    fn slow_request_log_names_only_plain_method_identifiers() {
        assert_eq!(loggable_method("agent.list"), Some("agent.list"));
        assert_eq!(
            loggable_method("resolve_project_id"),
            Some("resolve_project_id")
        );
        assert_eq!(loggable_method(""), None);
        assert_eq!(loggable_method("agent list"), None);
        assert_eq!(loggable_method("agent\nforged=1"), None);
        assert_eq!(loggable_method(&"a".repeat(65)), None);
    }

    #[tokio::test]
    async fn ready_after_ms_is_null_until_ready_and_set_once() {
        let handler = ProjectsHandler::new().unwrap();
        let before = handler.health().await.metrics.unwrap();
        assert!(before["readyAfterMs"].is_null());

        let module_started_at = Instant::now();
        let first_ready_at = module_started_at + Duration::from_millis(12_345);
        let (first_dir, first_descriptor) = scratch_descriptor("ready-after-first-open");
        let first_store = RegistryStore::open(&first_descriptor).unwrap();
        install_store_with_time(
            &handler.store,
            &handler.health,
            &handler.catalog_sql,
            Ok(first_store),
            module_started_at,
            || first_ready_at,
        );
        let first_report = handler.health().await.metrics.unwrap();
        assert_eq!(first_report["readyAfterMs"], 12_345);

        let later_ready_at = module_started_at + Duration::from_secs(120);
        let (second_dir, second_descriptor) = scratch_descriptor("ready-after-second-open");
        let second_store = RegistryStore::open(&second_descriptor).unwrap();
        install_store_with_time(
            &handler.store,
            &handler.health,
            &handler.catalog_sql,
            Ok(second_store),
            module_started_at,
            || later_ready_at,
        );
        let second_report = handler.health().await.metrics.unwrap();
        assert_eq!(second_report["readyAfterMs"], 12_345);

        // Each install starts a startup-seed job holding a store handle.
        handler.catalog_sql.wait().await;
        drop(handler);
        std::fs::remove_dir_all(first_dir).unwrap();
        std::fs::remove_dir_all(second_dir).unwrap();
    }

    pub(super) fn canonical_test_path(path: impl AsRef<std::path::Path>) -> PathBuf {
        PathBuf::from(
            RegistryStore::canonical_mutation_root(path.as_ref().to_str().unwrap()).unwrap(),
        )
    }

    /// Stops only catch-up. A test that ends with sharing enabled must call
    /// `stop_store_tasks` instead: claim refresh then reads the store on a
    /// blocking thread, and Windows can't delete a scratch folder while it
    /// does.
    pub(super) async fn stop_catch_up(handler: &ProjectsHandler) {
        handler.stop_catch_up_task().await;
    }

    pub(super) async fn stop_store_tasks(handler: &ProjectsHandler) {
        handler.stop_store_tasks().await;
    }

    #[tokio::test]
    async fn the_module_start_path_installs_the_served_self_handle() {
        let (served, _, _) = served_handler(Instant::now()).unwrap();
        let this = served
            .0
            .this
            .get()
            .and_then(std::sync::Weak::upgrade)
            .expect("serve_module's handler has its self-handle");
        assert!(Arc::ptr_eq(&this, &served.0));
    }

    #[tokio::test]
    async fn route_admission_keeps_bind_handle_until_route_gone() {
        let handler = ProjectsHandler::new().unwrap();
        let handle = RouteHandle::detached(7, 3);
        let request = RouteBindRequest::new(
            handle,
            subc_protocol::RouteTarget::ToolProvider {
                module_id: MODULE_ID.into(),
            },
            subc_protocol::BindIdentity::new("test", "bind"),
        )
        .with_principal(Principal::Direct);
        handler.on_bind(&request).await;
        let key = route_key(&handle);
        let admission = handler.admission_for(key);
        assert_eq!(admission.handle, Some(handle));
        assert!(matches!(admission.principal, Some(Principal::Direct)));
        handler.on_route_gone(&handle).await;
        assert!(!handler.route_admissions().contains_key(&key));
        assert!(handler.admission_for(key).handle.is_none());
    }

    #[tokio::test]
    async fn federated_bind_refuses_unlinked_parents() {
        let handler = ProjectsHandler::new().unwrap();
        for (index, (state, admitted)) in [
            (Some(ParentState::Pending), false),
            (Some(ParentState::Ended), false),
            (Some(ParentState::Linked), true),
            (None, true),
        ]
        .into_iter()
        .enumerate()
        {
            let handle = RouteHandle::detached(7 + index as u16, 3);
            let request = RouteBindRequest::new(
                handle,
                subc_protocol::RouteTarget::ManagementSurface {
                    module_id: MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new("phone", "peer"),
            )
            .with_principal(reserved("callosum"))
            .with_scope(phone_stamp(None).with_parent_state(state));
            let decision = handler.on_bind(&request).await;
            assert_eq!(
                handler.route_admissions().contains_key(&route_key(&handle)),
                admitted,
                "{state:?}: {decision:?}"
            );
            if !admitted {
                assert!(
                    format!("{decision:?}").contains("scope_parent_not_linked"),
                    "{decision:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn hub_move_admission_table_limits_callosum_to_computer_status() {
        let handler = ProjectsHandler::new().unwrap();
        for (harness, principal, scope, write_refusal) in [
            (
                "fed-phone:012345",
                reserved("callosum"),
                Some(device_stamp(FederatedPeerClass::Computer)),
                Some("caller_forbidden"),
            ),
            (
                "fed-computer:012345",
                reserved("callosum"),
                Some(phone_stamp(None)),
                Some("write_not_permitted"),
            ),
            ("fed-computer:012345", reserved("callosum"), None, None),
            ("callosum-self", reserved("callosum"), None, None),
            ("local", Principal::Direct, None, None),
            (
                "local",
                reserved("prefrontal"),
                None,
                Some("write_not_permitted"),
            ),
            (
                "callosum-self",
                reserved("callosum"),
                Some(flow_stamp(Some("fl_nightly"))),
                Some("flow_scope_not_admitted"),
            ),
        ] {
            let handle = RouteHandle::detached(7, 3);
            let mut request = RouteBindRequest::new(
                handle,
                subc_protocol::RouteTarget::ToolProvider {
                    module_id: MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new(harness, "peer"),
            )
            .with_principal(principal);
            if let Some(scope) = scope {
                request = request.with_scope(scope);
            }
            handler.on_bind(&request).await;
            let key = route_key(&handle);
            assert!(handler.admit(hub_move::STATUS, key).is_ok(), "{harness}");
            let location = handler.admit("agent.where", key);
            if write_refusal == Some("caller_forbidden") {
                assert_eq!(location.unwrap_err().code, "caller_forbidden");
            } else {
                assert!(location.is_ok(), "{harness}");
            }
            for method in [hub_move::ADMIT, hub_move::CANCEL] {
                let result = handler.admit(method, key);
                if let Some(code) = write_refusal {
                    assert_eq!(result.unwrap_err().code, code, "{harness} {method}");
                } else {
                    assert!(result.is_ok(), "{harness} {method}: {result:?}");
                }
            }
        }
    }

    #[tokio::test]
    async fn catalog_install_target_admission_table_limits_callosum_to_phones() {
        let handler = ProjectsHandler::new().unwrap();
        for (principal, harness, scope, refusal) in [
            (Principal::Direct, "local", None, None),
            (
                reserved("callosum"),
                "arbitrary-harness",
                Some(phone_stamp(None)),
                None,
            ),
            (
                reserved("callosum"),
                "fed-phone:012345",
                Some(device_stamp(FederatedPeerClass::Computer)),
                Some("caller_forbidden"),
            ),
            (
                reserved("callosum"),
                "fed-phone:012345",
                Some(device_stamp(FederatedPeerClass::App)),
                Some("caller_forbidden"),
            ),
            (
                reserved("callosum"),
                "fed-phone:012345",
                None,
                Some("caller_forbidden"),
            ),
            (
                reserved("callosum"),
                "callosum-self",
                None,
                Some("caller_forbidden"),
            ),
            (
                reserved("callosum"),
                "fed-phone:012345",
                Some(flow_stamp(Some("catalog-flow"))),
                Some("flow_scope_not_admitted"),
            ),
            (
                Principal::Direct,
                "local",
                Some(flow_stamp(Some("catalog-flow"))),
                Some("flow_scope_not_admitted"),
            ),
            (
                reserved("prefrontal"),
                "fed-phone:012345",
                Some(phone_stamp(None)),
                Some("caller_forbidden"),
            ),
            (
                reserved("callosum"),
                "fed-phone:012345",
                Some(phone_stamp(Some(subc_protocol::scope::RemoteClaim::agent(
                    "agent_0000000000000042",
                )))),
                Some("caller_forbidden"),
            ),
        ] {
            let handle = RouteHandle::detached(7, 3);
            let mut request = RouteBindRequest::new(
                handle,
                subc_protocol::RouteTarget::ToolProvider {
                    module_id: MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new(harness, "peer"),
            )
            .with_principal(principal.clone());
            if let Some(scope) = scope {
                request = request.with_scope(scope);
            }
            handler.on_bind(&request).await;
            let key = route_key(&handle);
            let result = handler.admit(catalog_install_target::SET, key);
            assert_eq!(
                result.as_ref().err().map(|error| error.code.as_str()),
                refusal,
                "{principal:?} {harness} {refusal:?}"
            );
            assert_eq!(
                handler
                    .admit(catalog_install_target::UPDATE_PREVIEW, key)
                    .is_ok(),
                refusal.is_none(),
                "preview: {principal:?} {harness} {refusal:?}"
            );
        }
    }

    #[tokio::test]
    async fn hub_join_history_matches_status_admission() {
        let handler = ProjectsHandler::new().unwrap();
        let handle = RouteHandle::detached(7, 3);
        let request = RouteBindRequest::new(
            handle,
            subc_protocol::RouteTarget::ToolProvider {
                module_id: MODULE_ID.into(),
            },
            subc_protocol::BindIdentity::new("fed-computer:012345", "peer"),
        )
        .with_principal(reserved("callosum"))
        .with_scope(device_stamp(FederatedPeerClass::Computer));
        handler.on_bind(&request).await;
        let key = route_key(&handle);
        for method in [hub_join::STATUS, hub_join::HISTORY] {
            let body = serde_json::to_vec(&json!({"method":method,"params":{}})).unwrap();
            let outcome = handler.handle_served_request(&body, key).await;
            assert!(
                matches!(&outcome, HandlerOutcome::Error { code, .. } if code == "caller_forbidden"),
                "{method}: {outcome:?}"
            );
        }
    }

    #[tokio::test]
    async fn local_only_operations_require_unscoped_routes_even_with_no_federated_claim() {
        let handler = ProjectsHandler::new().unwrap();
        let handle = RouteHandle::detached(7, 3);
        let key = route_key(&handle);
        // Even a principal that would be permitted on a local route cannot
        // use one of these operations under a paired device's scope.
        for (principal, method, params) in [
            (Principal::Direct, store_origin::ADOPT, json!({})),
            (reserved("entorhinal"), "agent_data.describe", json!({})),
            (reserved("basal"), catalog_use::SET, json!({})),
            (
                reserved("plexus"),
                role_leases::ACK,
                json!({"role":"connector_home","seq":1}),
            ),
        ] {
            let mut scope = device_stamp(FederatedPeerClass::Computer);
            scope
                .attributes
                .federated
                .as_mut()
                .unwrap()
                .origin_principal = Some(principal.clone());
            let request = RouteBindRequest::new(
                handle,
                subc_protocol::RouteTarget::ManagementSurface {
                    module_id: MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new("peer", "test"),
            )
            .with_principal(principal)
            .with_scope(scope);
            handler.on_bind(&request).await;
            let body = serde_json::to_vec(&json!({"method":method,"params":params})).unwrap();
            let outcome = handler.handle_served_request(&body, key).await;
            assert!(
                matches!(&outcome, HandlerOutcome::Error { code, .. } if code == "caller_forbidden"),
                "{method}: {outcome:?}"
            );
        }
    }

    #[test]
    fn hub_move_manifest_shares_only_the_status_query_with_computers() {
        let manifest = serde_json::to_value(manifest()).unwrap();
        let shares = manifest["role_declarations"]["peer-sharing/v1"]["shares"]
            .as_array()
            .unwrap();
        assert_eq!(shares.len(), 1);
        assert_eq!(shares[0]["id"], "hub-move");
        assert_eq!(shares[0]["label"], "Check this computer during a hub move");
        assert_eq!(shares[0]["operations"], json!([hub_move::STATUS]));
        assert_eq!(shares[0]["peer_classes"], json!(["computer"]));
    }

    pub(super) fn reserved(module_id: &str) -> Principal {
        Principal::Reserved {
            module_id: module_id.to_string(),
        }
    }

    #[test]
    fn every_agent_operation_has_its_own_catalog_description() {
        let mut seen = std::collections::BTreeSet::new();
        for method in agent_reads::READ_METHODS
            .iter()
            .chain(agent_ops::MUTATING_METHODS.iter())
            .chain(sessions::READ_METHODS.iter())
            .chain([
                &sessions::REGISTER_SESSION,
                &sessions::END_SESSION,
                &sessions::SET_SESSION_NETWORK,
                &sessions::SET_DATA_REFS,
            ])
            .chain([
                &claims::WHERE,
                &claims::WHERE_MANY,
                &claims::WAITING_FOR,
                &claims::REFRESH,
            ])
        {
            let description = agent_operation_description(method);
            assert!(!description.is_empty(), "{method} has no description");
            assert!(
                seen.insert(description),
                "{method} repeats another agent operation's description"
            );
        }
    }

    #[test]
    fn writes_are_refused_unless_the_operator_or_the_executive_opened_the_route() {
        // Self-admitted methods have their own admission rule in `admit`;
        // `authorize_write` passes them through for every principal, which
        // `self_admitted_methods_pass_the_write_gate_for_every_principal` pins.
        for method in MUTATING_METHODS
            .iter()
            .filter(|method| !SELF_ADMITTED_METHODS.contains(method))
        {
            let folder_job_write =
                matches!(*method, "project.folder_add" | "project.folder_cancel");
            let direct = authorize_write(method, Some(&Principal::Direct));
            if *method == user_profile::SET
                || folder_job_write
                || is_confirmed_folder_write(method)
                || project_pack::CONFIRMED.contains(method)
            {
                assert_eq!(direct.unwrap_err().code, "operator_presence_unavailable");
            } else if *method == catalog_hire::METHOD {
                assert_eq!(direct.unwrap_err().code, "caller_forbidden");
            } else if agent_ops::MUTATING_METHODS.contains(method) {
                assert_eq!(
                    direct.unwrap_err().code,
                    "direct_identity_write_not_admitted",
                    "{method} from direct"
                );
            } else {
                assert!(direct.is_ok(), "{method} from direct");
            }
            let executive = authorize_write(method, Some(&reserved(WRITER_MODULE)));
            if *method == store_origin::ADOPT
                || *method == restore_ops::TAKE_ALL
                || folder_job_write
                || is_confirmed_folder_write(method)
                || project_pack::CONFIRMED.contains(method)
                || matches!(
                    *method,
                    "unapprove_root"
                        | "unapprove_project"
                        | "set_workspace_root"
                        | workspace_approval::UNAPPROVE
                )
                || *method == "move_root_to_new_project"
                || *method == "identity_log.enable"
                || hub_move::WRITES.contains(method)
                || hub_join::WRITES.contains(method)
                || hub_reconcile::WRITES.contains(method)
                || *method == "placement.backfill"
                || catalog_ops::WRITES.contains(method)
                || *method == catalog_publish::PUBLISH
                || *method == catalog_publish::PUBLISH_RELEASE
                || catalog_publish::STATUS_WRITES.contains(method)
                || *method == catalog_seed::SEED
                || *method == project_pack::SEED
            {
                assert_eq!(executive.unwrap_err().code, "write_not_permitted");
            } else if matches!(
                *method,
                "agent.repair_workspaces" | "agent.apply_avatar_manifest" | "agent.dispose_many"
            ) {
                assert_eq!(executive.unwrap_err().code, "direct_caller_required");
            } else {
                assert!(executive.is_ok(), "{method} from {WRITER_MODULE}");
            }
            for refused in [
                Some(reserved("aft")),
                Some(reserved("prefrontal-core")),
                Some(reserved("prefrontal-x")),
                Some(Principal::Unverified),
                None,
            ] {
                let error = authorize_write(method, refused.as_ref())
                    .expect_err("a write from any other principal must be refused");
                assert_eq!(
                    error.code,
                    if matches!(*method, user_profile::SET | catalog_hire::METHOD) {
                        "caller_forbidden"
                    } else if matches!(
                        *method,
                        "agent.repair_workspaces"
                            | "agent.apply_avatar_manifest"
                            | "agent.dispose_many"
                    ) {
                        "direct_caller_required"
                    } else {
                        "write_not_permitted"
                    },
                    "{method} from {refused:?}"
                );
            }
        }
    }

    /// A self-admitted method must reach its own rule in `admit` whoever
    /// called: refusing it here by module name would refuse a correctly bound
    /// capability provider that is not the executive.
    #[test]
    fn self_admitted_methods_pass_the_write_gate_for_every_principal() {
        assert_eq!(
            SELF_ADMITTED_METHODS,
            [
                "catalog.ack_activation",
                "catalog.install_target_set",
                "agent.register_session",
                "agent.end_session",
                "agent.set_session_network",
                "agent.set_data_refs",
                "agent.refresh_claims",
                "member.set_name",
                "role.take",
                "role.lease.ack",
                "role.lease.release",
                "role.lease.yield",
                "agent.take",
                "agent.move",
                "agent.archive",
                "agent.restore",
                "agent.archive_cancel",
                "agent.restore_cancel",
                "agent.move_abort",
                "agent.set_lid_close_moves",
                "permissions.revoke",
                "catalog.use_set",
                "catalog.use_clear",
                "catalog.use_sync",
                "hub.move_committed",
                "hub.leave_prepare",
                "hub.leave_finalize",
                "hub.leave_abort",
                "mail.prepare",
                "mail.commit",
                "mail.restriction_ack",
            ]
        );
        for method in SELF_ADMITTED_METHODS {
            assert!(MUTATING_METHODS.contains(method), "{method} is a mutation");
            assert!(!agent_ops::MUTATING_METHODS.contains(method));
            assert!(!agent_ops::CONFIRMABLE_METHODS.contains(method));
            for principal in [
                Some(Principal::Direct),
                Some(reserved(WRITER_MODULE)),
                Some(reserved("thalamus-harness")),
                Some(Principal::Unverified),
                None,
            ] {
                assert!(
                    authorize_write(method, principal.as_ref()).is_ok(),
                    "{method} from {principal:?}"
                );
            }
        }
    }

    #[test]
    fn queries_are_answered_for_every_principal() {
        for method in [
            "resolve",
            "resolve_project_id",
            "resolve_remote",
            "enumerate",
            "journal_tail",
            "verify",
            hub_move::STATUS,
            hub_join::REPORT,
            hub_join::STATUS,
            hub_join::HISTORY,
        ] {
            for principal in [Some(reserved("aft")), Some(Principal::Unverified), None] {
                assert!(
                    authorize_write(method, principal.as_ref()).is_ok(),
                    "{method}"
                );
            }
        }
    }

    /// A stamp as the daemon would send it for a route opened under a flow's
    /// scope, parsed from JSON so the test does not depend on how the protocol
    /// crate builds one.
    pub(super) fn flow_stamp(flow_id: Option<&str>) -> ScopeStamp {
        let mut attributes = serde_json::Map::new();
        attributes.insert("agent_id".into(), json!("agent_0123456789abcdef"));
        if let Some(flow_id) = flow_id {
            attributes.insert("flow_id".into(), json!(flow_id));
        }
        serde_json::from_value(json!({
            "owner": {"kind": "reserved", "module_id": WRITER_MODULE},
            "ref": "head:agent_0123456789abcdef",
            "scope_epoch": 1,
            "kind": "head",
            "attributes": attributes,
            "owner_authorized": true,
        }))
        .expect("a stamp the daemon could send")
    }

    pub(super) fn device_stamp(class: FederatedPeerClass) -> ScopeStamp {
        let facts = FederatedAttributes::new(
            class,
            "012345".into(),
            "fixture-pairing".into(),
            "Paired device".into(),
        );
        ScopeStamp::new(reserved("callosum"), "device", 1, ScopeKind::Federated).with_attributes(
            subc_protocol::scope::ScopeAttributes::default().with_federated(Some(facts)),
        )
    }

    pub(super) fn app_stamp() -> ScopeStamp {
        device_stamp(FederatedPeerClass::App)
    }

    pub(super) fn phone_stamp(claim: Option<subc_protocol::scope::RemoteClaim>) -> ScopeStamp {
        let mut stamp = device_stamp(FederatedPeerClass::Phone);
        stamp.attributes.federated.as_mut().unwrap().remote_claim = claim;
        stamp
    }

    #[test]
    fn a_bind_records_the_flow_its_scope_belongs_to() {
        let flow = RouteAdmission::from_bind(
            Some(reserved(WRITER_MODULE)),
            Some(&flow_stamp(Some("fl_nightly"))),
        );
        assert_eq!(flow.flow_id.as_deref(), Some("fl_nightly"));

        let head =
            RouteAdmission::from_bind(Some(reserved(WRITER_MODULE)), Some(&flow_stamp(None)));
        assert_eq!(head.flow_id, None, "a scope without a flow records none");

        let unscoped = RouteAdmission::from_bind(Some(Principal::Direct), None);
        assert_eq!(unscoped.flow_id, None, "an unscoped route records none");
    }

    /// The executive can open a route under a flow's scope, so the principal on
    /// such a route is the executive's own. That must not let the flow write.
    #[test]
    fn a_flow_scoped_route_cannot_write_even_with_the_executives_principal() {
        let admission = RouteAdmission::from_bind(
            Some(reserved(WRITER_MODULE)),
            Some(&flow_stamp(Some("fl_nightly"))),
        );
        assert!(
            authorize_write("attach_derived_parent", admission.principal.as_ref()).is_ok(),
            "on the principal alone this write would be admitted, which is the gap"
        );
        for method in MUTATING_METHODS {
            let error = refuse_flow_write(method, admission.flow_id.as_deref())
                .expect_err("a flow must not change the registry");
            assert_eq!(error.code, "flow_scope_not_admitted", "{method}");
        }
        for method in [
            "resolve",
            "resolve_project_id",
            "resolve_remote",
            "enumerate",
            "journal_tail",
            "verify",
        ] {
            assert!(
                refuse_flow_write(method, admission.flow_id.as_deref()).is_ok(),
                "{method} is a read and answers every caller alike"
            );
        }
        for method in MUTATING_METHODS {
            assert!(
                refuse_flow_write(method, None).is_ok(),
                "{method} on a route with no flow is left to authorize_write"
            );
        }
    }

    /// The handler admits through `admit`, so this pins that the flow check is
    /// actually applied to a bound route, not only that the check exists.
    #[test]
    fn the_handler_refuses_a_write_on_a_bound_flow_route() {
        let handler = ProjectsHandler::new().unwrap();
        let flow_route: RouteKey = (7, 1);
        let head_route: RouteKey = (8, 1);
        let direct_route: RouteKey = (8, 2);
        handler.route_admissions().insert(
            flow_route,
            RouteAdmission::from_bind(
                Some(reserved(WRITER_MODULE)),
                Some(&flow_stamp(Some("fl_nightly"))),
            ),
        );
        handler.route_admissions().insert(
            head_route,
            RouteAdmission::from_bind(Some(reserved(WRITER_MODULE)), Some(&flow_stamp(None))),
        );
        handler.route_admissions().insert(
            direct_route,
            RouteAdmission::from_bind(Some(Principal::Direct), None),
        );

        let error = handler
            .admit("register", flow_route)
            .expect_err("a flow route must not write");
        assert_eq!(error.code, "flow_scope_not_admitted");
        assert_eq!(
            handler
                .admit("refresh_root_key", flow_route)
                .unwrap_err()
                .code,
            "flow_scope_not_admitted"
        );
        assert_eq!(
            handler
                .admit("approve_projects", flow_route)
                .unwrap_err()
                .code,
            "flow_scope_not_admitted"
        );
        assert!(handler.admit("refresh_root_key", direct_route).is_ok());
        assert!(handler.admit("refresh_root_key", head_route).is_ok());
        assert!(
            handler.admit("enumerate", flow_route).is_ok(),
            "reads stay open"
        );
        assert!(
            handler.admit("attach_derived_parent", head_route).is_ok(),
            "the executive's own scoped route still writes"
        );
        assert_eq!(
            handler.admit("register", (9, 1)).unwrap_err().code,
            "write_not_permitted",
            "an unknown route has no principal and is refused"
        );
    }

    /// A mutation added to the manifest but missing from the write list would
    /// be callable by anyone. Derive the list's completeness from the manifest
    /// the module declares, so the two cannot drift apart.
    #[test]
    fn every_declared_mutation_is_write_checked() {
        let manifest = manifest();
        let mut declared = Vec::new();
        for role in &manifest.provides {
            if let ProviderRole::ManagementSurface { operations, .. } = role {
                declared.extend(
                    operations
                        .iter()
                        .filter(|operation| operation.kind == ManagementOperationKind::Mutate)
                        .map(|operation| operation.name.clone()),
                );
            }
        }
        assert!(
            !declared.is_empty(),
            "the manifest declares no mutations; the test would pass vacuously"
        );
        for name in &declared {
            assert!(
                MUTATING_METHODS.contains(&name.as_str()),
                "declared mutation '{name}' is not write-checked"
            );
        }
    }

    /// A fresh store directory per call. Parallel tests often share a label and
    /// start in the same millisecond, so the name also carries a per-process
    /// counter; without it two tests open one store and the second fails on
    /// the first's writer lease. Labels are restricted to portable filename
    /// characters because callers also use principal names such as `reserved:core`.
    pub(super) fn scratch_descriptor(name: &str) -> (PathBuf, StorageDescriptor) {
        scratch_descriptor_in(&std::env::temp_dir(), name)
    }

    pub(super) fn scratch_descriptor_in(
        root: &std::path::Path,
        name: &str,
    ) -> (PathBuf, StorageDescriptor) {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let name: String = name
            .chars()
            .map(|character| {
                if character.is_ascii_alphanumeric() || matches!(character, '.' | '_' | '-') {
                    character
                } else {
                    '-'
                }
            })
            .collect();
        let dir = root.join(format!(
            "entorhinal-{name}-{}-{}-{}",
            std::process::id(),
            unix_millis(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let descriptor = StorageDescriptor {
            module_id: MODULE_ID.to_string(),
            storage_namespace: DEFAULT_STORAGE_NAMESPACE.to_string(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: dir.join("store.db").to_string_lossy().into_owned(),
            },
        };
        (dir, descriptor)
    }

    #[test]
    fn scratch_descriptor_sanitizes_labels_and_keeps_unique_suffixes() {
        let label = "reserved:core/\\*?\"<>| é";
        let (first, _) = scratch_descriptor(label);
        let (second, _) = scratch_descriptor(label);
        assert_ne!(
            first, second,
            "sanitized labels must retain the unique counter"
        );
        for path in [first, second] {
            let name = path.file_name().unwrap().to_str().unwrap();
            assert!(name.starts_with("entorhinal-reserved-core"), "{name}");
            assert!(
                name.chars()
                    .all(|character| character.is_ascii_alphanumeric()
                        || matches!(character, '.' | '_' | '-')),
                "{name}"
            );
            std::fs::remove_dir_all(path).unwrap();
        }
    }

    pub(crate) fn hello_ack(descriptor: &StorageDescriptor) -> ModuleHelloAckBody {
        ModuleHelloAckBody {
            negotiated_ver: 1,
            subc_ops: Vec::new(),
            subc_capabilities: Vec::new(),
            storage: Some(serde_json::to_value(descriptor).unwrap()),
            machine_id: None,
            resume_token: None,
        }
    }

    fn execute_on(
        handler: &ProjectsHandler,
        key: RouteKey,
        method: &str,
        params: Value,
    ) -> Vec<u8> {
        handler
            .execute(
                WireRequest {
                    method: method.into(),
                    params,
                },
                key,
            )
            .unwrap()
    }

    async fn served_on(
        handler: &ProjectsHandler,
        key: RouteKey,
        method: &str,
        params: Value,
    ) -> Vec<u8> {
        match handler
            .handle_served_request(
                &serde_json::to_vec(&json!({"method":method,"params":params})).unwrap(),
                key,
            )
            .await
        {
            HandlerOutcome::Response(body) => body,
            other => panic!("{method}: {other:?}"),
        }
    }

    fn ownership_handler(label: &str) -> (PathBuf, ProjectsHandler, String) {
        let (dir, descriptor) = scratch_descriptor(label);
        let root = dir.join("repo");
        std::fs::create_dir_all(&root).unwrap();
        for args in [
            vec!["init", "--quiet"],
            vec![
                "remote",
                "add",
                "origin",
                "https://github.com/ualtinok/opencode.git",
            ],
        ] {
            let out = std::process::Command::new("git")
                .arg("-C")
                .arg(&root)
                .args(&args)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
        let root = crate::tests::canonical_test_path(root)
            .to_string_lossy()
            .into_owned();
        let store = RegistryStore::open(&descriptor).unwrap();
        store
            .register(RegisterRequest {
                project_id: Some("pj-p".into()),
                name: "P".into(),
                roots: vec![root.clone()],
                ..Default::default()
            })
            .unwrap();
        let handler = ProjectsHandler::with_runtime("ownership-incarnation".into(), unix_millis);
        *handler.store.lock().unwrap() = Some(store);
        (dir, handler, root)
    }

    // Install a shared key image directly: admission and query tests do not
    // depend on a transport or pretend to enable a real shared log.
    pub(super) fn log_surface_handler(label: &str) -> (PathBuf, ProjectsHandler, String) {
        let (dir, handler, root) = ownership_handler(label);
        handler.with_store(|s| s.apply_entry("identity_log.enable", "{}", "test", None, |tx| {
            tx.execute("UPDATE identity_log_state SET state='enabled'", [])?;
            tx.execute("INSERT INTO project_root_key(project_id,kind,root_key,created_at) VALUES('pj-p','remote','ualtinok/opencode',1),('pj-p','label','local',1)", [])?;
            tx.execute("UPDATE project_root SET root_key_kind='remote',root_key='ualtinok/opencode' WHERE project_id='pj-p'", [])?;
            Ok(())
        })).unwrap();
        (dir, handler, root)
    }

    fn attach_checkout(dir: &std::path::Path, name: &str) -> String {
        let path = dir.join(name);
        std::fs::create_dir_all(&path).unwrap();
        for args in [
            vec!["init", "--quiet"],
            vec![
                "remote",
                "add",
                "origin",
                "https://github.com/ualtinok/opencode.git",
            ],
        ] {
            let out = std::process::Command::new("git")
                .arg("-C")
                .arg(&path)
                .args(args)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "{}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
        crate::tests::canonical_test_path(path)
            .to_string_lossy()
            .into_owned()
    }

    #[test]
    fn the_handler_refuses_a_write_from_the_retired_prefrontal_name() {
        let (dir, handler, _) = log_surface_handler("retired-prefrontal-admission");
        let params = json!({"projectId":"pj-p","workspaceId":"team","workspaceName":"Team"});
        let request = || WireRequest {
            method: "assign_workspace".into(),
            params: params.clone(),
        };
        let old_route = (80, 1);
        let current_route = (81, 1);
        for (key, name) in [
            (old_route, "prefrontal-core"),
            (current_route, "prefrontal"),
        ] {
            handler
                .route_admissions()
                .insert(key, RouteAdmission::from_bind(Some(reserved(name)), None));
        }

        let before = handler.with_store(RegistryStore::generation).unwrap();
        let Err(error) = handler.execute(request(), old_route) else {
            panic!("the retired prefrontal name was admitted to assign_workspace");
        };
        assert_eq!(error.code, "write_not_permitted");
        assert_eq!(
            handler.with_store(RegistryStore::generation).unwrap(),
            before
        );
        let reply: Value =
            serde_json::from_slice(&handler.execute(request(), current_route).unwrap()).unwrap();
        assert_eq!(reply["result"]["workspaceId"], "team");
        drop(handler);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn attach_surface_requires_direct_confirmation_and_attributes_journal_rows() {
        let (dir, handler, _) = log_surface_handler("attach-admission");
        let handler = handler.with_operator_confirmer(Arc::new(agent_ops::tests::Yes));
        {
            let key = (70, 1);
            handler.route_admissions().insert(
                key,
                RouteAdmission::from_bind(Some(Principal::Direct), None),
            );
            let root = attach_checkout(&dir, "clone");
            let reply: Value = serde_json::from_slice(
                &served_on(
                    &handler,
                    key,
                    "attach_root",
                    json!({"path":root,"actor":"operator"}),
                )
                .await,
            )
            .unwrap();
            assert_eq!(reply["result"]["projectId"], "pj-p");
            assert_eq!(
                reply["result"]["rootKey"],
                json!({"kind":"remote","rootKey":"ualtinok/opencode"})
            );
            let trust = handler.with_store(|s| s.trust(&root)).unwrap();
            let trust = serde_json::to_value(trust).unwrap();
            let record = trust["rootRecords"]
                .as_array()
                .unwrap()
                .iter()
                .find(|r| r["root"] == root)
                .unwrap();
            assert_eq!(record["identity"], "bound");
            assert_eq!(record["approval"]["state"], "approved");
            let tail = handler.with_store(|s| s.journal_tail(0, 100)).unwrap();
            let rows: Vec<_> = tail
                .entries
                .iter()
                .filter(|row| row.op == "attach_root" || row.op == "root_key.assign")
                .rev()
                .take(2)
                .collect();
            assert_eq!(
                rows.len(),
                2,
                "attachment must journal its write and key mapping"
            );
            for row in rows {
                assert_eq!(row.principal.as_deref(), Some("direct"));
            }
        }
        let before = handler.with_store(RegistryStore::generation).unwrap();
        for (index, principal) in [
            Some(reserved("plexus")),
            Some(reserved(WRITER_MODULE)),
            Some(Principal::Unverified),
            None,
        ]
        .into_iter()
        .enumerate()
        {
            let key = (80 + index as u16, 1);
            handler
                .route_admissions()
                .insert(key, RouteAdmission::from_bind(principal, None));
            let error = handler
                .execute(
                    WireRequest {
                        method: "attach_root".into(),
                        params: Value::Null,
                    },
                    key,
                )
                .unwrap_err();
            assert_eq!(error.code, "write_not_permitted");
        }
        assert_eq!(
            handler.with_store(RegistryStore::generation).unwrap(),
            before
        );
        drop(handler);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn attach_surface_flow_routes_refuse_mutations_before_decoding() {
        let handler = ProjectsHandler::new().unwrap();
        for (index, principal) in [Principal::Direct, reserved(WRITER_MODULE)]
            .into_iter()
            .enumerate()
        {
            let key = (90 + index as u16, 1);
            handler.route_admissions().insert(
                key,
                RouteAdmission::from_bind(Some(principal), Some(&flow_stamp(Some("fl_attach")))),
            );
            for method in ["attach_root", "identity_log.enable"] {
                let error = handler
                    .execute(
                        WireRequest {
                            method: method.into(),
                            params: Value::Null,
                        },
                        key,
                    )
                    .unwrap_err();
                assert_eq!(error.code, "flow_scope_not_admitted", "{method}");
            }
        }
    }

    #[test]
    fn attach_surface_queries_answer_every_principal_on_flow_routes() {
        let (dir, handler, original) = log_surface_handler("attach-queries");
        let path = attach_checkout(&dir, "preview");
        let before = handler.with_store(RegistryStore::generation).unwrap();
        for (index, principal) in [
            Some(Principal::Direct),
            Some(reserved(WRITER_MODULE)),
            Some(reserved("plexus")),
            Some(Principal::Unverified),
            None,
        ]
        .into_iter()
        .enumerate()
        {
            let key = (100 + index as u16, 1);
            handler.route_admissions().insert(
                key,
                RouteAdmission::from_bind(principal, Some(&flow_stamp(Some("fl_queries")))),
            );
            for (method, params, expected) in [
                (
                    "resolve_root_key",
                    json!({"projectId":"pj-p","kind":"remote","rootKey":"ualtinok/opencode"}),
                    json!({"roots":[original]}),
                ),
                (
                    "preview_attach_root",
                    json!({"path":path}),
                    json!({"projectId":"pj-p","root":path,"rootKey":{"kind":"remote","rootKey":"ualtinok/opencode"}}),
                ),
                (
                    "identity_log.status",
                    json!({}),
                    json!({"state":"enabled","lastAppliedPosition":0,"lastSeenHead":0,"pendingWriteCount":0,"lastError":null,"lastErrorAt":null}),
                ),
            ] {
                let reply: Value =
                    serde_json::from_slice(&execute_on(&handler, key, method, params)).unwrap();
                let mut expected = expected;
                expected["incarnation"] = json!("ownership-incarnation");
                assert_eq!(reply["result"], expected, "{method}");
            }
        }
        assert_eq!(
            handler.with_store(RegistryStore::generation).unwrap(),
            before
        );
        assert!(!std::path::Path::new(&path)
            .join(".git")
            .join(entorhinal_core::INCARNATION_FILE)
            .exists());
        drop(handler);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn attach_surface_enable_is_direct_only_and_fails_closed() {
        let (dir, descriptor) = scratch_descriptor("enable-admission");
        let mut handler = ProjectsHandler::with_runtime("enable-test".into(), || 700);
        let prompts = Arc::new(crate::served_vectors::Approve {
            summaries: Mutex::default(),
        });
        handler.operator_confirmer = prompts.clone();
        assert!(handler.hub_switch.is_none());
        *handler.store.lock().unwrap() = Some(RegistryStore::open(&descriptor).unwrap());
        let before = handler
            .with_store(RegistryStore::identity_log_status)
            .unwrap();
        let head = handler.with_store(RegistryStore::generation).unwrap();
        for (index, principal) in [
            Some(Principal::Direct),
            Some(reserved(WRITER_MODULE)),
            Some(reserved("plexus")),
            Some(Principal::Unverified),
            None,
        ]
        .into_iter()
        .enumerate()
        {
            let key = (110 + index as u16, 1);
            handler
                .route_admissions()
                .insert(key, RouteAdmission::from_bind(principal.clone(), None));
            for params in [
                json!({}),
                json!({"extra":true}),
                json!({"without_agents":"yes"}),
                json!(true),
            ] {
                let expected = if principal != Some(Principal::Direct) {
                    "write_not_permitted"
                } else if params == json!({}) {
                    "hub_not_ready"
                } else {
                    "invalid_request"
                };
                let body =
                    serde_json::to_vec(&json!({"method":"identity_log.enable","params":params}))
                        .unwrap();
                let outcome = handler.handle_served_request(&body, key).await;
                assert!(
                    matches!(outcome, HandlerOutcome::Error { ref code, .. } if code == expected),
                    "{expected}: {outcome:?}"
                );
            }
        }
        assert!(prompts.summaries.lock().unwrap().is_empty());
        assert_eq!(
            handler
                .with_store(RegistryStore::identity_log_status)
                .unwrap(),
            before
        );
        assert_eq!(handler.with_store(RegistryStore::generation).unwrap(), head);
        drop(handler);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn ownership_write_admission_and_principal_attribution() {
        let (dir, handler, root) = ownership_handler("ownership-admission");
        for (key, principal, names, label) in [
            ((31, 1), Principal::Direct, json!([]), "direct"),
            (
                (32, 1),
                reserved(WRITER_MODULE),
                json!(["origin"]),
                "reserved:prefrontal",
            ),
        ] {
            handler
                .route_admissions()
                .insert(key, RouteAdmission::from_bind(Some(principal), None));
            let out = execute_on(
                &handler,
                key,
                "set_owned_remotes",
                json!({"root":root,"remotes":names,"actor":"operator"}),
            );
            assert_eq!(
                serde_json::from_slice::<Value>(&out).unwrap()["result"]["remotes"],
                names
            );
            let tail = handler.with_store(|s| s.journal_tail(0, 100)).unwrap();
            let row = tail.entries.last().unwrap();
            assert_eq!(row.op, "set_owned_remotes");
            assert_eq!(row.principal.as_deref(), Some(label));
            assert_eq!(row.actor, "operator");
        }
        let before = handler.with_store(RegistryStore::generation).unwrap();
        handler.route_admissions().insert(
            (33, 1),
            RouteAdmission::from_bind(Some(reserved("plexus")), None),
        );
        let err = handler
            .execute(
                WireRequest {
                    method: "set_owned_remotes".into(),
                    params: json!({"root":root,"remotes":[]}),
                },
                (33, 1),
            )
            .unwrap_err();
        assert_eq!(err.code, "write_not_permitted");
        assert_eq!(
            handler.with_store(RegistryStore::generation).unwrap(),
            before
        );
        drop(handler);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn ownership_flow_route_refuses_write() {
        let (dir, handler, root) = ownership_handler("ownership-flow");
        handler.route_admissions().insert(
            (34, 1),
            RouteAdmission::from_bind(
                Some(reserved(WRITER_MODULE)),
                Some(&flow_stamp(Some("fl_ownership"))),
            ),
        );
        let before = handler.with_store(RegistryStore::generation).unwrap();
        let err = handler
            .execute(
                WireRequest {
                    method: "set_owned_remotes".into(),
                    params: json!({"root":root,"remotes":[]}),
                },
                (34, 1),
            )
            .unwrap_err();
        assert_eq!(err.code, "flow_scope_not_admitted");
        assert_eq!(
            handler.with_store(RegistryStore::generation).unwrap(),
            before
        );
        drop(handler);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn ownership_query_is_open_and_carries_read_metadata_and_manifest() {
        let (dir, handler, root) = ownership_handler("ownership-query");
        for (index, principal) in [
            Some(Principal::Direct),
            Some(reserved(WRITER_MODULE)),
            Some(reserved("plexus")),
            Some(Principal::Unverified),
            None,
        ]
        .into_iter()
        .enumerate()
        {
            let key = (40 + index as u16, 1);
            handler.route_admissions().insert(
                key,
                RouteAdmission::from_bind(principal, Some(&flow_stamp(Some("fl_read")))),
            );
            let reply: Value = serde_json::from_slice(&execute_on(
                &handler,
                key,
                "resolve_remote",
                json!({"owner":"UALTINOK","repo":"OpenCode"}),
            ))
            .unwrap();
            assert_eq!(
                reply,
                json!({"result":{"status":"found","projectId":"pj-p","root":root,"generation":1,"incarnation":"ownership-incarnation"}})
            );
        }
        let manifest = serde_json::to_value(manifest()).unwrap();
        let operations = manifest["provides"][0]["operations"].as_array().unwrap();
        for (name, kind) in [("resolve_remote", "query"), ("set_owned_remotes", "mutate")] {
            let operation = operations
                .iter()
                .find(|op| op["name"] == name)
                .expect("ownership operation declared");
            assert_eq!(operation["kind"], kind);
        }
        drop(handler);
        std::fs::remove_dir_all(dir).unwrap();
    }

    fn journal_repo(dir: &std::path::Path, name: &str) -> String {
        let root = dir.join(name);
        std::fs::create_dir_all(root.join(".git")).unwrap();
        crate::tests::canonical_test_path(root)
            .to_string_lossy()
            .into_owned()
    }

    #[tokio::test]
    // Intentionally hold the store lock while checking atomics-only health.
    #[allow(clippy::await_holding_lock)]
    async fn cached_mutation_retry_cannot_lower_the_health_generation() {
        let (dir, descriptor) = scratch_descriptor("health-generation");
        let handler = ProjectsHandler::new()
            .unwrap()
            .with_operator_confirmer(Arc::new(agent_ops::tests::Yes));
        *handler.store.lock().unwrap() = Some(RegistryStore::open(&descriptor).unwrap());
        let key = (72, 1);
        handler.route_admissions().insert(
            key,
            RouteAdmission::from_bind(Some(Principal::Direct), None),
        );
        let first_params =
            json!({"projectId":"pj-first", "name":"First", "requestKey":"first-key"});
        let first = served_on(&handler, key, "register", first_params.clone()).await;
        let second = served_on(
            &handler,
            key,
            "register",
            json!({"projectId":"pj-second", "name":"Second", "requestKey":"second-key"}),
        )
        .await;
        let generation = |bytes: &[u8]| {
            serde_json::from_slice::<Value>(bytes).unwrap()["result"]["generation"]
                .as_i64()
                .unwrap()
        };
        assert!(generation(&second) > generation(&first));
        let retried = served_on(&handler, key, "register", first_params).await;
        assert_eq!(retried, first);
        // Holding the store mutex cannot block the atomics-only health path.
        let guard = handler.store.lock().unwrap();
        let health = handler.health().await.metrics.unwrap();
        assert_eq!(health["generation"], generation(&second));
        drop(guard);
        assert_eq!(
            handler.with_store(|s| s.generation()).unwrap(),
            generation(&second)
        );
        drop(handler);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn control_ops_advertises_enumerate_and_generation() {
        let handler = ProjectsHandler::with_runtime("gen-ops-incarnation".into(), unix_millis);
        assert_eq!(
            handler.control_ops(),
            vec![
                "projects.enumerate".to_string(),
                "projects.generation".to_string()
            ]
        );

        let unknown = handler
            .on_control_request(
                "projects.other",
                json!({"op":"projects.other"}),
                tokio_util::sync::CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert_eq!(unknown.code, "unsupported_op");
    }

    #[tokio::test]
    async fn control_generation_refuses_before_store_open() {
        let handler = ProjectsHandler::with_runtime("gen-closed-incarnation".into(), unix_millis);
        let closed = handler
            .on_control_request(
                "projects.generation",
                json!({"op":"projects.generation"}),
                tokio_util::sync::CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert_eq!(
            (closed.code.as_str(), closed.message.as_str()),
            ("unavailable", "store not open yet")
        );
    }

    #[tokio::test]
    async fn projects_generation_matches_enumerate_and_tracks_local_writes() {
        let (dir, descriptor) = scratch_descriptor("projects-generation-control");
        let handler = ProjectsHandler::with_runtime("gen-control-incarnation".into(), unix_millis)
            .with_operator_confirmer(Arc::new(agent_ops::tests::Yes));
        let store = RegistryStore::open(&descriptor).unwrap();
        *handler.store.lock().unwrap() = Some(store.clone());
        let key = (72, 1);
        handler.route_admissions().insert(
            key,
            RouteAdmission::from_bind(Some(Principal::Direct), None),
        );

        let read_generation = |reply: &Value| -> i64 {
            assert_eq!(reply["op"], "projects.generation");
            assert_eq!(reply["result"]["incarnation"], "gen-control-incarnation");
            assert_eq!(reply["result"].as_object().unwrap().len(), 2);
            reply["result"]["generation"].as_i64().unwrap()
        };
        let generation_control = |body: Value| {
            let handler = &handler;
            async move {
                handler
                    .on_control_request(
                        "projects.generation",
                        body,
                        tokio_util::sync::CancellationToken::new(),
                    )
                    .await
                    .unwrap()
            }
        };

        let initial = generation_control(json!({"op":"projects.generation"})).await;
        let initial_generation = read_generation(&initial);
        assert_eq!(
            initial_generation,
            handler.with_store(|s| s.generation()).unwrap()
        );

        // Register and approve a root without calling `enumerate` first: the
        // health gauge and `projects.generation` must track each journal write.
        let root = journal_repo(&dir, "checkout");
        std::fs::write(
            Path::new(&root).join(".git/config"),
            "[core]\n\tbare = false\n",
        )
        .unwrap();
        served_on(
            &handler,
            key,
            "register",
            json!({"projectId":"pj-gen", "name":"Gen", "roots":[root], "requestKey":"gen-register-key"}),
        )
        .await;
        let after_register = generation_control(json!({})).await;
        let after_register_gen = read_generation(&after_register);
        assert!(after_register_gen > initial_generation);
        assert_eq!(
            after_register_gen,
            handler.with_store(|s| s.generation()).unwrap()
        );

        // Registration already approves the root, so withdraw its approval
        // before approving again to guarantee `approve_root` appends a row.
        served_on(&handler, key, "unapprove_root", json!({"root":root})).await;
        served_on(&handler, key, "approve_root", json!({"root":root})).await;
        let after_approve = generation_control(json!({})).await;
        let after_approve_gen = read_generation(&after_approve);
        assert!(after_approve_gen > after_register_gen);
        assert_eq!(
            after_approve_gen,
            handler.with_store(|s| s.generation()).unwrap()
        );

        // A local journal write that does not go through `record_mutation` or
        // `record_query` leaves `health.generation` behind. `projects.generation`
        // must still report the new journal head immediately.
        let cached_health_gen = handler.health.generation.load(Ordering::Relaxed);
        store
            .apply_entry("fixture.generation_probe", "{}", "fixture", None, |_tx| {
                Ok(())
            })
            .unwrap();
        let after_local_write = generation_control(json!({})).await;
        let after_local_write_gen = read_generation(&after_local_write);
        assert_eq!(
            handler.health.generation.load(Ordering::Relaxed),
            cached_health_gen
        );
        assert!(after_local_write_gen > cached_health_gen);

        // Each `projects.generation` call runs one journal-head read snapshot and
        // never runs `enumerate`.
        let read_snapshots = Arc::new(AtomicU64::new(0));
        let hook_snapshots = Arc::clone(&read_snapshots);
        store.set_read_hook(Some(Arc::new(move || {
            hook_snapshots.fetch_add(1, Ordering::Relaxed);
        })));
        let enumerate_count_before = handler.health.enumerate_count.load(Ordering::Relaxed);
        let snapshots_before = read_snapshots.load(Ordering::Relaxed);
        let repeated_first = generation_control(json!({})).await;
        let repeated_second = generation_control(json!({})).await;
        let snapshots_used = read_snapshots.load(Ordering::Relaxed) - snapshots_before;
        store.set_read_hook(None);
        assert_eq!(snapshots_used, 2);
        assert_eq!(repeated_first, repeated_second);
        assert_eq!(read_generation(&repeated_first), after_local_write_gen);
        assert_eq!(
            handler.health.enumerate_count.load(Ordering::Relaxed),
            enumerate_count_before
        );

        let enumerate_control = handler
            .on_control_request(
                "projects.enumerate",
                json!({}),
                tokio_util::sync::CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(
            repeated_first["result"]["generation"],
            enumerate_control["result"]["generation"]
        );
        assert_eq!(
            repeated_first["result"]["incarnation"],
            enumerate_control["result"]["incarnation"]
        );

        // Removing the checkout on disk does not change what `projects.generation`
        // reports and never makes it fail.
        std::fs::remove_dir_all(&root).unwrap();
        let after_folder_removed = generation_control(json!({})).await;
        assert_eq!(after_folder_removed, repeated_first);
        let enumerate_after_removal = handler
            .on_control_request(
                "projects.enumerate",
                json!({}),
                tokio_util::sync::CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(
            after_folder_removed["result"]["generation"],
            enumerate_after_removal["result"]["generation"]
        );
        assert_eq!(
            after_folder_removed["result"]["incarnation"],
            enumerate_after_removal["result"]["incarnation"]
        );

        let unknown = handler
            .on_control_request(
                "projects.unknown",
                json!({}),
                tokio_util::sync::CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert_eq!(unknown.code, "unsupported_op");

        drop(handler);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn requests_attribute_all_project_and_secondary_binding_rows_to_the_bound_principal() {
        {
            let expected = "direct";
            let (dir, descriptor) = scratch_descriptor(expected);
            let dir = crate::tests::canonical_test_path(dir);
            let handler = ProjectsHandler::new()
                .unwrap()
                .with_operator_confirmer(Arc::new(agent_ops::tests::Yes));
            let store = RegistryStore::open(&descriptor).unwrap();
            *handler.store.lock().unwrap() = Some(store);
            let key = (71, 1);
            handler.route_admissions().insert(
                key,
                RouteAdmission::from_bind(Some(Principal::Direct), None),
            );
            let root = journal_repo(&dir, "first");
            let second = journal_repo(&dir, "second");
            let third = journal_repo(&dir, "third");
            served_on(
                &handler,
                key,
                "register",
                json!({"projectId":"pj-project", "name":"Project", "roots":[root,second], "actor":"request actor", "requestKey":"register-key"}),
            ).await;
            served_on(
                &handler,
                key,
                "add_root",
                json!({"projectId":"pj-project", "root":third, "actor":null}),
            )
            .await;
            served_on(
                &handler,
                key,
                "approve_project",
                json!({"canonicalRoot":root}),
            )
            .await;
            let record = handler
                .with_store(|s| Ok(s.trust(&root)?.root_fields.unwrap().root_records.remove(0)))
                .unwrap();
            let container = dir.join("workers");
            std::fs::create_dir_all(&container).unwrap();
            execute_on(
                &handler,
                key,
                "attach_derived_parent",
                json!({"projectId":"pj-project", "root":root, "incarnation":record.incarnation.unwrap().value, "registrationEpoch":record.registration_epoch.unwrap(), "container":container}),
            );
            execute_on(&handler, key, "unapprove_root", json!({"root":root}));
            served_on(&handler, key, "approve_root", json!({"root":root})).await;
            execute_on(
                &handler,
                key,
                "unapprove_project",
                json!({"canonicalRoot":root}),
            );
            execute_on(
                &handler,
                key,
                "assign_workspace",
                json!({"projectId":"pj-project", "workspaceId":"team", "workspaceName":"Team"}),
            );
            served_on(
                &handler,
                key,
                "set_workspace_root",
                json!({"workspaceId":"team", "root":dir}),
            )
            .await;
            execute_on(
                &handler,
                key,
                "upgrade_implicit",
                json!({"projectId":"pj-project", "implicitId":entorhinal_core::implicit_project_id(&root), "name":"Renamed", "roots":[root]}),
            );
            execute_on(
                &handler,
                key,
                "remove_root",
                json!({"projectId":"pj-project", "root":third}),
            );
            let seed = journal_repo(&dir, "seed");
            execute_on(
                &handler,
                key,
                "seed_import",
                json!({"source":"mc", "excludeHomeScoped":false, "payload":{"pairs":[{"mcIdentity":"git:seed", "canonicalRoot":seed}]}}),
            );

            let before = handler.with_store(|s| s.enumerate(None)).unwrap();
            let rows = handler
                .with_store(|s| s.journal_tail(0, 100))
                .unwrap()
                .entries;
            assert_eq!(
                rows.iter().map(|row| row.op.as_str()).collect::<Vec<_>>(),
                [
                    "register",
                    "bind_root",
                    "approve_root",
                    "bind_root",
                    "approve_root",
                    "add_root",
                    "bind_root",
                    "approve_root",
                    "attach_derived_parent",
                    "unapprove_root",
                    "approve_root",
                    "unapprove_root",
                    "unapprove_root",
                    "unapprove_root",
                    "assign_workspace",
                    "set_workspace_root",
                    "upgrade_implicit",
                    "remove_root",
                    "seed_import",
                ]
            );
            assert_eq!(rows[0].actor, "request actor");
            assert_eq!(rows[1].actor, "request actor");
            assert_eq!(rows[5].actor, "module");
            for row in &rows {
                assert_eq!(
                    row.principal.as_deref(),
                    Some(expected),
                    "{} at seq {}",
                    row.op,
                    row.seq
                );
            }
            execute_on(&handler, key, "rebuild", json!({}));
            let after = handler.with_store(|s| s.enumerate(None)).unwrap();
            assert_eq!(
                serde_json::to_value(before).unwrap(),
                serde_json::to_value(after).unwrap()
            );
            let rebuilt_rows = handler
                .with_store(|s| s.journal_tail(0, 100))
                .unwrap()
                .entries;
            assert_eq!(
                serde_json::to_value(&rows).unwrap(),
                serde_json::to_value(&rebuilt_rows).unwrap()
            );
            assert_eq!(
                rows.iter().map(|row| &row.principal).collect::<Vec<_>>(),
                rebuilt_rows
                    .iter()
                    .map(|row| &row.principal)
                    .collect::<Vec<_>>()
            );

            let before_removals = handler.with_store(|s| s.generation()).unwrap();
            handler
                .with_store(|store| {
                    let writer = store.with_principal(expected);
                    writer.remove(entorhinal_core::RemoveRequest {
                        workspace_id: Some("team".into()),
                        ..Default::default()
                    })?;
                    writer.remove(entorhinal_core::RemoveRequest {
                        project_id: Some("pj-project".into()),
                        ..Default::default()
                    })?;
                    Ok(())
                })
                .unwrap();
            let removals = handler
                .with_store(|s| s.journal_tail(before_removals, 100))
                .unwrap()
                .entries;
            assert_eq!(
                removals
                    .iter()
                    .map(|row| row.op.as_str())
                    .collect::<Vec<_>>(),
                ["remove", "remove"]
            );
            for row in removals {
                assert_eq!(row.principal.as_deref(), Some(expected));
            }
            drop(handler);
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[tokio::test]
    async fn rebind_wire_repairs_checkout_and_approve_then_succeeds() {
        for principal in [Principal::Direct, reserved(WRITER_MODULE)] {
            let (dir, handler, root) = ownership_handler("rebind-wire");
            let handler = handler.with_operator_confirmer(Arc::new(agent_ops::tests::Yes));
            let key = (73, 1);
            let operator = (74, 1);
            handler.route_admissions().insert(
                operator,
                RouteAdmission::from_bind(Some(Principal::Direct), None),
            );
            handler.route_admissions().insert(
                key,
                RouteAdmission::from_bind(Some(principal.clone()), None),
            );
            handler
                .with_store(|s| s.bind_root(&root, "entorhinal"))
                .unwrap();
            served_on(
                &handler,
                operator,
                "approve_project",
                json!({"canonicalRoot":root}),
            )
            .await;
            let before = handler.with_store(|s| s.trust(&root)).unwrap();
            let old_epoch = before.root_fields.unwrap().root_records[0]
                .registration_epoch
                .clone();
            std::fs::remove_dir_all(Path::new(&root).join(".git")).unwrap();
            let init = std::process::Command::new("git")
                .args(["-C", &root, "init", "-q"])
                .output()
                .unwrap();
            assert!(
                init.status.success(),
                "{}",
                String::from_utf8_lossy(&init.stderr)
            );
            let head = handler.with_store(RegistryStore::generation).unwrap();
            let replaced = handler.with_store(|s| s.trust(&root)).unwrap();
            assert_eq!(
                replaced.root_fields.unwrap().root_records[0].identity,
                "replaced"
            );
            let bytes = handler
                .write_wait(
                    WireRequest {
                        method: "rebind_root".into(),
                        params: json!({"root":format!("{root}/.")}),
                    },
                    key,
                    tokio::time::Instant::now(),
                )
                .await
                .unwrap();
            let reply: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(reply["result"]["projectId"], "pj-p");
            assert_eq!(reply["result"]["canonicalRoot"], root);
            assert_eq!(reply["result"]["oldIdentity"], "replaced");
            assert_eq!(reply["result"]["identity"], "bound");
            assert_eq!(reply["result"]["approval"]["state"], "unapproved");
            assert_eq!(reply["result"]["noop"], false);
            assert_ne!(reply["result"]["registrationEpoch"], json!(old_epoch));
            let rows = handler
                .with_store(|s| s.journal_tail(head, 10))
                .unwrap()
                .entries;
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].op, "bind_root");
            assert_eq!(rows[0].actor, "entorhinal");
            assert_eq!(
                rows[0].principal.as_deref(),
                Some(principal_label(Some(&principal)).as_str())
            );
            let noop: Value = serde_json::from_slice(&execute_on(
                &handler,
                key,
                "rebind_root",
                json!({"root":root}),
            ))
            .unwrap();
            assert_eq!(noop["result"]["noop"], true);
            assert!(handler
                .with_store(|s| s.journal_tail(rows[0].seq, 10))
                .unwrap()
                .entries
                .is_empty());
            served_on(
                &handler,
                operator,
                "approve_project",
                json!({"canonicalRoot":root}),
            )
            .await;
            let approved = handler.with_store(|s| s.trust(&root)).unwrap();
            assert_eq!(
                approved.root_fields.unwrap().root_records[0].approval.state,
                "approved"
            );
            assert!(handler.with_store(RegistryStore::verify).unwrap().ok);
            assert!(
                handler
                    .with_store(RegistryStore::rebuild)
                    .unwrap()
                    .replay
                    .ok
            );
            assert!(handler.with_store(RegistryStore::verify).unwrap().ok);
            drop(handler);
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[tokio::test]
    async fn rebind_wire_refuses_flow_and_unadmitted_principal_without_binding() {
        let (dir, handler, root) = ownership_handler("rebind-admission");
        let head = handler.with_store(RegistryStore::generation).unwrap();
        for (index, principal, flow, expected) in [
            (
                1,
                Some(Principal::Direct),
                Some("flow"),
                "flow_scope_not_admitted",
            ),
            (
                2,
                Some(reserved(WRITER_MODULE)),
                Some("flow"),
                "flow_scope_not_admitted",
            ),
            (
                3,
                Some(reserved("other-module")),
                None,
                "write_not_permitted",
            ),
            (4, None, None, "write_not_permitted"),
        ] {
            let key = (73, index);
            let mut admission = RouteAdmission::from_bind(principal, None);
            admission.flow_id = flow.map(str::to_owned);
            handler.route_admissions().insert(key, admission);
            let error = handler
                .write_wait(
                    WireRequest {
                        method: "rebind_root".into(),
                        params: json!({"root":root}),
                    },
                    key,
                    tokio::time::Instant::now(),
                )
                .await
                .unwrap_err();
            assert_eq!(error.code, expected);
        }
        assert_eq!(handler.with_store(RegistryStore::generation).unwrap(), head);
        assert!(!Path::new(&root)
            .join(".git/cortexkit-root-incarnation")
            .exists());
        drop(handler);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn startup_binding_uses_entorhinal_and_later_request_binding_uses_direct() {
        let (dir, descriptor) = scratch_descriptor("startup-principal");
        let handler = ProjectsHandler::new()
            .unwrap()
            .with_operator_confirmer(Arc::new(agent_ops::tests::Yes));
        let store = RegistryStore::open(&descriptor).unwrap();
        let root = journal_repo(&dir, "before-restart");
        store
            .with_principal("reserved:prefrontal-core")
            .register(RegisterRequest {
                project_id: Some("pj-project".into()),
                name: "Project".into(),
                roots: vec![root],
                ..Default::default()
            })
            .unwrap();
        drop(store);
        let store = RegistryStore::open(&descriptor).unwrap();
        let reports = store.bind_unbound_roots("entorhinal").unwrap();
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].outcome, "bound");
        *handler.store.lock().unwrap() = Some(store);
        let key = (72, 2);
        handler.route_admissions().insert(
            key,
            RouteAdmission::from_bind(Some(Principal::Direct), None),
        );
        let added = journal_repo(&dir, "after-restart");
        served_on(
            &handler,
            key,
            "add_root",
            json!({"projectId":"pj-project", "root":added}),
        )
        .await;
        let rows = handler
            .with_store(|s| s.journal_tail(0, 10))
            .unwrap()
            .entries;
        assert_eq!(
            rows.iter().map(|row| row.op.as_str()).collect::<Vec<_>>(),
            [
                "register",
                "bind_root",
                "add_root",
                "bind_root",
                "approve_root"
            ]
        );
        assert_eq!(
            rows.iter()
                .map(|row| row.principal.as_deref())
                .collect::<Vec<_>>(),
            [
                Some("reserved:prefrontal-core"),
                Some("entorhinal"),
                Some("direct"),
                Some("direct"),
                Some("direct")
            ]
        );
        drop(handler);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn journal_principal_labels_are_pinned_and_refused_routes_append_nothing() {
        assert_eq!(principal_label(Some(&Principal::Direct)), "direct");
        assert_eq!(
            principal_label(Some(&reserved("another-module"))),
            "reserved:another-module"
        );
        assert_eq!(principal_label(Some(&Principal::Unverified)), "unverified");
        let (dir, descriptor) = scratch_descriptor("refused-principal");
        let handler = ProjectsHandler::new().unwrap();
        *handler.store.lock().unwrap() = Some(RegistryStore::open(&descriptor).unwrap());
        for (index, principal) in [
            None,
            Some(Principal::Unverified),
            Some(reserved("another-module")),
        ]
        .into_iter()
        .enumerate()
        {
            let key = (73, index as u32);
            handler
                .route_admissions()
                .insert(key, RouteAdmission::from_bind(principal, None));
            let error = handler
                .execute(
                    WireRequest {
                        method: "register".into(),
                        params: json!({"name":"Not admitted"}),
                    },
                    key,
                )
                .unwrap_err();
            assert_eq!(error.code, "write_not_permitted");
            assert_eq!(handler.with_store(|s| s.generation()).unwrap(), 0);
        }
        drop(handler);
        std::fs::remove_dir_all(dir).unwrap();
    }

    async fn wait_until_settled(handler: &ProjectsHandler, budget: Duration) -> Duration {
        let started = Instant::now();
        while handler.health.store_opening.load(Ordering::Acquire) {
            assert!(
                started.elapsed() < budget,
                "open did not settle within {budget:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        started.elapsed()
    }

    // The predecessor shape from the E2E rig: the previous instance still
    // holds the store's kernel lease while the new one registers. The lease
    // releases the instant the holder drops, and the open must then succeed
    // without a restart; health reads degraded, never failing, in between.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn open_retries_while_a_predecessor_still_holds_the_lease() {
        let (dir, descriptor) = scratch_descriptor("lease-held-then-released");
        let predecessor = RegistryStore::open(&descriptor).expect("predecessor opens");
        let mut handler = ProjectsHandler::new().unwrap();
        // A budget far longer than the wait below: if the open settles at all
        // within that wait, it picked the lease up on release rather than by
        // running out the budget. That proves promptness without timing a
        // real clock, which varies with machine load.
        handler.lease_retry_budget = Duration::from_secs(120);

        handler.on_hello_ack(&hello_ack(&descriptor)).await;
        let during = handler.health().await;
        assert_eq!(during.status, HealthStatus::Degraded, "{during:?}");
        assert_eq!(
            during.summary.as_deref(),
            Some("Waiting for the previous run to release the Fonsos and Projects store.")
        );
        assert!(
            during
                .detail
                .as_deref()
                .unwrap_or("")
                .contains("predecessor"),
            "{during:?}"
        );
        assert!(
            handler.store.lock().unwrap().is_none(),
            "no store until the lease is free"
        );

        tokio::time::sleep(Duration::from_millis(300)).await;
        drop(predecessor);

        wait_until_settled(&handler, Duration::from_secs(30)).await;
        let after = handler.health().await;
        assert_eq!(after.status, HealthStatus::Ok, "{after:?}");
        assert_eq!(after.summary, None);
        assert!(handler.store.lock().unwrap().is_some());
        // Opening the store starts every background task, and the catalog
        // poll's first pass runs on the other runtime thread with its own
        // store handle. Stop and await all of them before deleting the folder:
        // a handle still open in that pass makes Windows refuse the delete
        // (OS error 32), which Linux and macOS never show.
        stop_store_tasks(&handler).await;
        drop(handler);
        std::fs::remove_dir_all(dir).unwrap();
    }

    // A hold that outlasts the budget is a second live writer: the refusal
    // is reported as today, after the budget and not much later.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn open_gives_up_on_a_lease_held_past_the_budget() {
        let (dir, descriptor) = scratch_descriptor("lease-held-past-budget");
        let _other_writer = RegistryStore::open(&descriptor).expect("other writer opens");
        let mut handler = ProjectsHandler::new().unwrap();
        handler.lease_retry_budget = Duration::from_millis(300);

        handler.on_hello_ack(&hello_ack(&descriptor)).await;
        wait_until_settled(&handler, Duration::from_secs(3)).await;
        let after = handler.health().await;
        assert_eq!(after.status, HealthStatus::Failing, "{after:?}");
        assert!(handler.store.lock().unwrap().is_none());
        stop_catch_up(&handler).await;
        drop(handler);
        drop(_other_writer);
        std::fs::remove_dir_all(dir).unwrap();
    }

    // Only the lease is retried. Any other open error is the same fail-once
    // it always was: no retry task, failing at once.
    #[tokio::test]
    async fn a_non_lease_open_error_fails_once_without_retrying() {
        let (dir, mut descriptor) = scratch_descriptor("unopenable");
        let blocker = dir.join("not-a-directory");
        std::fs::write(&blocker, b"file").unwrap();
        descriptor.backend = StorageBackend::Sqlite {
            path: blocker.join("store.db").to_string_lossy().into_owned(),
        };
        let handler = ProjectsHandler::new().unwrap();

        // Failing at once means no inline retry: every retry waits on a Tokio
        // timer before reopening, so the HELLO_ACK handler must be finished on
        // its first poll. This replaces a wall-clock budget, which a loaded
        // machine could exceed without any retry happening.
        {
            use std::future::Future;
            use std::task::{Context, Waker};
            assert!(
                std::pin::pin!(handler.on_hello_ack(&hello_ack(&descriptor)))
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_ready(),
                "a non-lease error must fail without waiting to retry"
            );
        }
        assert!(
            !handler.health.store_opening.load(Ordering::Relaxed),
            "a non-lease error must not start the retry task"
        );
        let after = handler.health().await;
        assert_eq!(after.status, HealthStatus::Failing, "{after:?}");
        assert_eq!(
            after.summary.as_deref(),
            Some("The Fonsos and Projects store isn't open.")
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn health_summarizes_an_identity_log_failure() {
        let handler = ProjectsHandler::with_runtime("log-health".into(), || 7);
        handler.health.store_ready.store(true, Ordering::Relaxed);
        handler.health.log_state.store(5, Ordering::Relaxed);

        let report = handler.health().await;
        assert_eq!(report.status, HealthStatus::Degraded);
        assert_eq!(
            report.summary.as_deref(),
            Some("Shared Fonso and project records aren't syncing with the hub.")
        );
    }

    #[tokio::test]
    async fn health_summarizes_a_move_error() {
        let handler = ProjectsHandler::with_runtime("move-health".into(), || 7);
        handler.health.store_ready.store(true, Ordering::Relaxed);
        handler.health.move_errors.store(1, Ordering::Relaxed);

        let report = handler.health().await;
        assert_eq!(report.status, HealthStatus::Degraded);
        assert_eq!(
            report.summary.as_deref(),
            Some("A Fonso move between computers hit an error.")
        );
    }

    #[tokio::test]
    async fn enumerate_annotation_joins_liveness_by_project_id() {
        let handler = ProjectsHandler::with_runtime("activity".into(), || 7);
        {
            let mut state = handler.liveness.lock().unwrap();
            for (session, project, status, activity) in [
                ("s1", "p1", "active", 500),
                ("s2", "p1", "idle", 900),
                ("s3", "unrelated", "active", 999),
            ] {
                state
                    .bus
                    .apply(liveness_bus::Update::Put(
                        session.into(),
                        serde_json::to_vec(&json!({"harness":"pi","sessionId":session,
                        "state":status,"lastActivityMs":activity,"projectId":project}))
                        .unwrap(),
                    ))
                    .unwrap();
            }
            liveness_bus::tests::reconcile(&mut state);
        }
        let mut reply = entorhinal_core::EnumerateReply {
            generation: 1,
            workspaces: vec![],
            projects: vec![
                entorhinal_core::ProjectView {
                    project_id: "p1".into(),
                    name: "p1".into(),
                    roots: vec!["/w/proj".into()],
                    rootless: false,
                    implicit: false,
                    ref_kind: "local".into(),
                    device_fingerprint: None,
                    workspace_id: None,
                    last_route_activity_ms: None,
                    root_records: None,
                    shared_repositories: vec![],
                },
                entorhinal_core::ProjectView {
                    project_id: "p2".into(),
                    name: "p2".into(),
                    roots: vec!["/w/other".into()],
                    rootless: false,
                    implicit: false,
                    ref_kind: "local".into(),
                    device_fingerprint: None,
                    workspace_id: None,
                    last_route_activity_ms: None,
                    root_records: None,
                    shared_repositories: vec![],
                },
            ],
        };
        handler.annotate_liveness(&mut reply);
        // Only matching project ids contribute, even if another session is newer.
        assert_eq!(reply.projects[0].last_route_activity_ms, Some(900));
        handler
            .liveness
            .lock()
            .unwrap()
            .bus
            .apply(liveness_bus::Update::Delete("s2".into()))
            .unwrap();
        handler.annotate_liveness(&mut reply);
        assert_eq!(
            reply.projects[0].last_route_activity_ms,
            Some(500),
            "the remaining matching session must contribute"
        );
        handler
            .liveness
            .lock()
            .unwrap()
            .bus
            .apply(liveness_bus::Update::Delete("s1".into()))
            .unwrap();
        handler.annotate_liveness(&mut reply);
        assert_eq!(
            reply.projects[0].last_route_activity_ms, None,
            "unrelated project ids must not contribute"
        );
        // No live session touches p2: annotation stays None, not zero.
        assert_eq!(reply.projects[1].last_route_activity_ms, None);
    }

    #[test]
    fn manifest_names_the_module_for_settings() {
        // Settings shows the readable name with the project's own name under it.
        let manifest = manifest();
        assert_eq!(
            manifest.display_name.as_deref(),
            Some("Fonsos and Projects")
        );
        assert_eq!(manifest.module_name.as_deref(), Some("Entorhinal"));
        assert_eq!(manifest.icon.as_deref(), Some("folder-kanban"));
    }

    #[test]
    fn manifest_declares_the_paired_operations_it_serves() {
        let value = serde_json::to_value(manifest()).expect("manifest serializes");
        assert_eq!(value["hosts_third_party_code"], json!(false));
        let declared = &value["provider_declarations"]["callosum"];
        assert_eq!(declared["version"], json!(1));
        // The vault reads the claustrum entry verbatim as entorhinal's declared
        // grant; any drift here fails closed as `installation_not_bound` on clone.
        assert_eq!(
            value["provider_declarations"]["claustrum"],
            json!({"v": 1, "grants": [{"exact": "opaque:cortexkit-github", "operation": "installation_token"}]}),
            "the declared vault grant must match the vault's published sample exactly"
        );
        let served: std::collections::BTreeSet<_> = value["provides"][0]["operations"]
            .as_array()
            .unwrap()
            .iter()
            .map(|operation| operation["name"].as_str().unwrap().to_owned())
            .collect();
        let phone = declared["phone_operations"].as_array().unwrap();
        assert_eq!(phone.len(), PHONE_OPERATIONS.len());
        for operation in [
            "catalog.install_target_set",
            "catalog.update_preview",
            "project.set_domain",
            "project.set_pack",
            "project.clear_pack",
            "project.pack_change_preview",
        ] {
            assert!(
                phone.iter().any(|entry| {
                    entry["name"] == operation && entry["audience"] == json!(["phone"])
                }),
                "missing phone declaration for {operation}"
            );
        }
        for operation in [
            "approve_project",
            "approve_projects",
            "approve_root",
            "approve_root_confirmed",
            "approve_workspace_root",
            "approve_workspace_root_confirmed",
            "attach_root",
            "catalog.check_updates",
            "catalog.review_apply",
            "catalog.review_apply_checked",
            "catalog.auto_updates_set",
            "catalog.review_prepare",
            "catalog.review_picked_grants",
            "catalog.preview_release",
            "catalog.publish_release",
            "catalog.publishable_scopes",
        ] {
            assert!(
                phone.iter().any(|entry| {
                    entry["name"] == operation && entry["audience"] == json!(["app", "phone"])
                }),
                "missing app-and-phone declaration for {operation}"
            );
        }
        let apps: std::collections::BTreeSet<_> = phone
            .iter()
            .filter(|entry| {
                entry["audience"]
                    .as_array()
                    .unwrap()
                    .contains(&json!("app"))
            })
            .map(|entry| entry["name"].as_str().unwrap())
            .collect();
        assert_eq!(
            apps,
            [
                "add_root",
                "agent.archive",
                "agent.archive_cancel",
                "agent.archive_status",
                "agent.archive_targets",
                "agent.archive_watch",
                "agent.archives",
                "agent.current_sessions",
                "agent.current_sessions_watch",
                "agent.for_session",
                "agent.move",
                "agent.move_abort",
                "agent.move_status",
                "agent.moves",
                "agent.session_for_harness",
                "agent.sessions",
                "agent.sessions_watch",
                "approve_project",
                "approve_projects",
                "approve_root",
                "approve_root_confirmed",
                "approve_workspace_root",
                "approve_workspace_root_confirmed",
                "assign_workspace",
                "attach_root",
                catalog_poll::CHECK_UPDATES,
                catalog_auto_updates::SET,
                "catalog.installed",
                "catalog.installed_watch",
                "catalog.preview_release",
                "catalog.publish_release",
                "catalog.publishable_scopes",
                "catalog.review_apply",
                "catalog.review_apply_checked",
                "catalog.review_compare",
                "catalog.review_get",
                "catalog.review_picked_grants",
                "catalog.review_prepare",
                "catalog.review_source",
                "catalog.review_status",
                record_creation::WORKSPACE,
                "enumerate",
                "project.computers",
                "project.computers_watch",
                project_folder::ADD,
                project_folder::JOB,
                project_folder::WATCH,
                project_folder::CANCEL,
                project_remove::PROJECT,
                project_remove::PROJECT_PREVIEW,
                project_remove::MERGE,
                project_remove::MERGE_PREVIEW,
                project_remove::RECEIPT,
                project_remove::RECEIPTS,
                project_remove::REMOVED,
                register_many::METHOD,
                relocate_root::METHOD,
                "register",
                "remove_root",
                "resolve",
                "set_workspace_root",
                project_remove::WORKSPACE,
                project_remove::WORKSPACE_PREVIEW,
            ]
            .into_iter()
            .collect()
        );
        let phones: std::collections::BTreeSet<_> = phone
            .iter()
            .filter(|entry| {
                entry["audience"]
                    .as_array()
                    .unwrap()
                    .contains(&json!("phone"))
            })
            .map(|entry| entry["name"].as_str().unwrap())
            .collect();
        assert_eq!(
            phones,
            [
                "agent.archive_targets",
                "agent.avatar_read",
                "agent.current_sessions",
                "agent.current_sessions_watch",
                "agent.fleet_identity",
                "agent.fleet_identity_watch",
                "agent.move",
                "agent.move_abort",
                "agent.move_status",
                "agent.moves",
                "agent.session_for_harness",
                "agent.sessions",
                "agent.where",
                "agent.where_many",
                "agent.where_watch",
                "approve_project",
                "approve_projects",
                "approve_root",
                "approve_root_confirmed",
                "approve_workspace_root",
                "approve_workspace_root_confirmed",
                "attach_root",
                "catalog.check_updates",
                catalog_auto_updates::SET,
                "catalog.install_target_set",
                "catalog.installed",
                "catalog.installed_watch",
                "catalog.preview_release",
                "catalog.publish_release",
                "catalog.publishable_scopes",
                "catalog.review_apply",
                "catalog.review_apply_checked",
                "catalog.review_compare",
                "catalog.review_get",
                "catalog.review_picked_grants",
                "catalog.review_prepare",
                "catalog.review_source",
                "catalog.review_status",
                "catalog.update_preview",
                "enumerate",
                "project.clear_pack",
                "project.computers",
                "project.computers_watch",
                "project.get_domain",
                "project.get_pack",
                "project.kinds",
                "project.merge",
                "project.merge_preview",
                "project.pack_change_preview",
                "project.remove",
                "project.remove_preview",
                project_remove::REMOVED,
                "project.set_domain",
                "project.set_pack",
                record_creation::WORKSPACE,
                "register",
                "user.get",
                "user.set",
                "workspace.remove",
                "workspace.remove_preview",
            ]
            .into_iter()
            .collect()
        );
        for name in [
            register_many::METHOD,
            relocate_root::METHOD,
            "assign_workspace",
            "set_workspace_root",
            project_folder::ADD,
            project_folder::CANCEL,
        ] {
            assert!(phone
                .iter()
                .any(|entry| { entry["name"] == name && entry["audience"] == json!(["app"]) }));
            assert!(
                value["provides"][0]["operations"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|op| op["name"] == name && op["kind"] == "mutate"),
                "{name}"
            );
        }
        assert!(phone.iter().any(|entry| entry["name"] == "enumerate"
            && entry["audience"]
                .as_array()
                .unwrap()
                .contains(&json!("phone"))));
        for name in [
            "project.computers",
            "project.computers_watch",
            project_remove::PROJECT,
            project_remove::PROJECT_PREVIEW,
            project_remove::WORKSPACE,
            project_remove::WORKSPACE_PREVIEW,
            project_remove::MERGE,
            project_remove::MERGE_PREVIEW,
        ] {
            assert!(
                phone
                    .iter()
                    .any(|entry| entry["name"] == name
                        && entry["audience"] == json!(["app", "phone"]))
            );
        }
        assert!(value["capabilities"]["provides"]
            .as_array()
            .unwrap()
            .contains(&json!("scope-federated/v1")));
        assert!(!phone
            .iter()
            .any(|entry| entry["name"] == catalog_app_install::TRUST_PUBLISHER));
        for entry in phone {
            let name = entry["name"].as_str().unwrap();
            assert_eq!(entry["surface"], "management", "{name}");
            let audience = entry["audience"].as_array().unwrap();
            assert!(!audience.is_empty(), "{name}");
            assert!(
                audience.iter().all(|who| who == "app"
                    || who == "phone"
                    || (who == "simulator"
                        && [catalog_installed::METHOD, watches::CATALOG_INSTALLED]
                            .contains(&name))),
                "{name}"
            );
            // Connected Devices grants exactly what is declared, so a typo
            // would leave the phone without an operation it calls.
            assert!(served.contains(name), "{name} is not a served operation");
        }
        // The daemon validates declarations at HELLO; this one must pass there.
        subc_protocol::provider_declarations::validate_hello_provider_declarations(
            &json!({"manifest": value}),
        )
        .expect("the daemon accepts the declaration");
    }

    #[test]
    fn phone_operations_declare_customer_readable_titles_and_descriptions() {
        let value = serde_json::to_value(manifest()).expect("manifest serializes");
        let declared = &value["provider_declarations"]["callosum"];
        let phone = declared["phone_operations"]
            .as_array()
            .expect("phone_operations is an array");
        assert_eq!(phone.len(), PHONE_OPERATIONS.len());

        let mut titles = std::collections::BTreeSet::new();
        for ((name, details), entry) in PHONE_OPERATIONS.iter().zip(phone.iter()) {
            assert_eq!(entry["surface"], json!("management"));
            assert_eq!(entry["name"], json!(name));
            assert_eq!(entry["audience"], json!(details.audience));
            assert_eq!(entry["title"], json!(details.title));
            assert_eq!(entry["description"], json!(details.description));

            for (field, max_chars) in [("title", 60), ("description", 120)] {
                let text = entry[field]
                    .as_str()
                    .unwrap_or_else(|| panic!("{name} {field} must be a string"));
                assert!(!text.is_empty(), "{name} {field} must not be empty");
                assert!(
                    text.chars().count() <= max_chars,
                    "{name} {field} exceeds {max_chars} characters: {text}"
                );
                assert_eq!(text.trim(), text, "{name} {field} must be trimmed");
                assert!(
                    !text.contains('\n') && !text.contains('\r'),
                    "{name} {field} must be single-line"
                );
                assert!(
                    text.chars().all(|c| !c.is_control()),
                    "{name} {field} must not contain control characters"
                );
                assert!(
                    !text.contains('—'),
                    "{name} {field} must not contain an em-dash"
                );
                let lower = text.to_lowercase();
                assert!(
                    !lower.contains("alfonso") && !lower.contains("agent"),
                    "{name} {field} must use Fonso wording for Fonsos"
                );
                assert!(
                    !text.contains("Mac"),
                    "{name} {field} must not use Mac wording"
                );
            }
            assert!(
                titles.insert(entry["title"].as_str().unwrap()),
                "duplicate phone operation title for {name}"
            );
        }

        // Titles and descriptions must still fit the daemon's compact JSON
        // budget per provider entry, or HELLO is refused at registration.
        let declaration_bytes = serde_json::to_vec(declared).unwrap().len();
        assert!(
            declaration_bytes <= 16_384 - 512,
            "Callosum declarations use {declaration_bytes} bytes and need 512 bytes of headroom"
        );
        subc_protocol::provider_declarations::validate_hello_provider_declarations(
            &json!({"manifest": value}),
        )
        .expect("the daemon accepts the declaration with titles and descriptions");
    }

    #[test]
    fn agent_requests_config_declares_the_bounded_live_enum() {
        let handler = ProjectsHandler::with_runtime("config-test".into(), || 7);
        let declaration = ModuleHandler::config_declaration(&handler)
            .expect("entorhinal declares its settings schema");
        let property = &declaration.schema["properties"]["agent_requests"];
        let values = json!(["ask_with_check", "ask_allow_always", "no_question"]);
        assert_eq!(property["type"], "string");
        assert_eq!(property["enum"], values);
        assert_eq!(property["default"], "ask_allow_always");
        assert_eq!(property["x-ck-bound"], "lower_only");
        assert_eq!(property["x-ck-ordering"], values);
        assert_eq!(property["x-ck-apply"], "live");
        assert_eq!(
            ["open", "balanced", "careful", "locked"]
                .map(|level| property["x-ck-safety"][level]["value"].clone()),
            [
                json!("no_question"),
                json!("ask_allow_always"),
                json!("ask_allow_always"),
                json!("ask_with_check"),
            ],
        );
        assert_eq!(
            declaration.schema["$schema"],
            "https://json-schema.org/draft/2020-12/schema",
        );
        // The daemon parses the declaration with the same schema rules, so a
        // schema this refuses (a missing `$schema` root, for one) is refused
        // there as `schema_invalid` and the module stays unadopted.
        subc_client_rs::config::Schema::new(declaration.schema.clone())
            .expect("the daemon's schema rules accept the declaration");
        // The daemon refuses any user file outside the user config
        // directory with `path_invalid`. Separators differ on Windows, so
        // compare with backslashes normalized away.
        let user_file = declaration.user_file.replace('\\', "/");
        assert!(
            user_file.ends_with("cortexkit/entorhinal.jsonc"),
            "unexpected user file: {}",
            declaration.user_file,
        );
        assert!(declaration.project_dirs.is_empty());
    }

    #[tokio::test]
    async fn agent_requests_config_uses_safe_mode_for_unreadable_values() {
        let handler = ProjectsHandler::with_runtime("config-apply-test".into(), || 7);
        use agent_requests::{apply_for_test, Mode};
        for invalid in [
            json!({"agent_requests":false}),
            json!({"agent_requests":"unknown"}),
        ] {
            apply_for_test(&handler, json!({"agent_requests":"no_question"})).await;
            assert_eq!(handler.agent_requests.get(), Mode::NoQuestion);
            apply_for_test(&handler, invalid).await;
            assert_eq!(handler.agent_requests.get(), Mode::AskWithCheck);
        }
        apply_for_test(&handler, json!({"agent_requests":"no_question"})).await;
        apply_for_test(&handler, json!({})).await;
        assert_eq!(handler.agent_requests.get(), Mode::AskAllowAlways);
    }

    #[test]
    fn manifest_confirms_exactly_folder_operations_routine_edits_and_target_install() {
        let value = serde_json::to_value(manifest()).unwrap();
        let decoded: ModuleManifest = serde_json::from_value(value).unwrap();
        let mut operations = decoded.confirm_operations.unwrap();
        operations.sort_unstable();
        assert_eq!(
            operations,
            [
                "add_root",
                "agent.create",
                "agent.rename",
                "agent.set_avatar",
                "agent.set_labels",
                "agent.update_tag",
                "approve_project",
                "approve_projects",
                "approve_root",
                "approve_workspace_root",
                "attach_root",
                "catalog.install_target_set",
                "project.folder_add",
                "project.folder_cancel",
                "project.register_many",
                "register",
                "set_workspace_root",
                "user.set",
            ]
        );
    }

    #[test]
    fn manifest_declares_the_projects_surface_and_all_skeleton_mutations() {
        let value = serde_json::to_value(manifest()).expect("manifest serializes");
        assert_eq!(value["module_id"], "entorhinal");
        // The daemon reads no trust tier or storage binding, so the manifest
        // declares neither; a fabricated value here would be the wire lying.
        assert!(value.get("trust_tier").is_none());
        assert!(value.get("bindings").is_none());
        let operations = value["provides"][0]["operations"].as_array().unwrap();
        assert!(!operations
            .iter()
            .any(|operation| operation["name"] == "projects.session_liveness"));
        assert!(operations
            .iter()
            .any(|operation| operation["name"] == "resolve"));
        assert!(operations
            .iter()
            .any(|operation| operation["name"] == "seed_import"));
        // Consumers declare this `required`, so its spelling is a contract.
        assert_eq!(
            value["capabilities"]["provides"],
            serde_json::json!([
                "project-identity/v1",
                "project-relocate-root/v1",
                "agent-identity/v1",
                "doctor/v1",
                "bind-no-project/v1",
                "scope-federated/v1",
                "permissions/v1",
                "grant-revoke/v1",
                "tool-provider/v1",
                "agent-data/v1",
                "call-modes/v1",
                "agent-session-role/v1",
                "agent-session-registration-revision/v1",
                "agent-current-sessions/v1",
                "catalog-review-picks-packages/v1",
                "catalog-review-picks-grant/v1",
                "catalog-review-flow-template-text/v1",
                "catalog-review-flow-template-words/v1",
                "agent-github-identity-cas/v1",
                "workspace-expected-root/v1",
                "agent-data-refs/v1",
                "hub-move-callosum/v1",
                "hub-admit-target/v1",
                "hub-admit-member/v1",
                "hub-leave/v1",
                "mail-assignments/v1",
                "mail-assignments-phone/v1",
                "operator-app/v1",
                "caller-attestation/v1"
            ])
        );
        assert_eq!(value["capabilities"]["requires"], json!([]));
        for (name, kind) in [
            ("attach_root", "mutate"),
            ("refresh_root_key", "mutate"),
            ("rebind_root", "mutate"),
            ("identity_log.enable", "mutate"),
            ("placement.backfill", "mutate"),
            ("placement.read", "query"),
            ("resolve_root_key", "query"),
            ("preview_attach_root", "query"),
            ("identity_log.status", "query"),
            ("agent.move", "mutate"),
            ("agent.move_status", "query"),
            ("agent.move_refs", "query"),
            ("agent.moves", "query"),
            ("agent.archives", "query"),
            ("agent.move_abort", "mutate"),
            ("agent.set_lid_close_moves", "mutate"),
            (hub_move::ADMIT, "mutate"),
            (hub_move::CANCEL, "mutate"),
            (hub_move::COMMITTED, "mutate"),
            (hub_move::STATUS, "query"),
            (hub_membership::METHOD, "query"),
            (hub_join::REPORT, "query"),
            (hub_join::APPLY, "mutate"),
            (hub_reconcile::REPORT, "query"),
            (hub_reconcile::APPLY, "mutate"),
            (hub_reconcile::STATUS, "query"),
            (hub_recovery::PUBLISH, "mutate"),
            (hub_recovery::READ, "query"),
            (hub_recovery::WITNESS, "query"),
            (hub_join::CANCEL, "mutate"),
            (hub_join::STATUS, "query"),
            (hub_join::HISTORY, "query"),
            (hub_leave::PREVIEW, "query"),
            (hub_leave::PREPARE, "mutate"),
            (hub_leave::FINALIZE, "mutate"),
            (hub_leave::ABORT, "mutate"),
            (retired_chats::METHOD, "query"),
            (current_sessions::QUERY, "query"),
            ("catalog.install_generation", "query"),
            ("catalog.install_status", "query"),
            ("catalog.ack_activation", "mutate"),
            ("catalog.publish", "mutate"),
            ("catalog.withdraw", "mutate"),
            ("catalog.unwithdraw", "mutate"),
            ("catalog.publishable_scopes", "query"),
        ] {
            let matches: Vec<_> = operations.iter().filter(|op| op["name"] == name).collect();
            assert_eq!(matches.len(), 1, "{name} must be declared exactly once");
            assert_eq!(matches[0]["kind"], kind, "{name}");
            if name.starts_with("agent.") {
                assert!(!agent_operation_description(name).is_empty(), "{name}");
            }
            if name == "catalog.publishable_scopes" {
                assert_eq!(matches[0]["description"], "List the publisher scopes whose vault keys are current at this computer's mapped registries (Direct or an unclaimed paired Desktop or phone).");
            }
        }
        assert!(subc_protocol::manifest::is_valid_capability_identifier(
            PROJECT_IDENTITY_CAPABILITY
        ));
    }

    #[test]
    fn every_declared_and_checked_capability_fits_daemon_grammar() {
        // Service ids have no identifier grammar; routing compares their exact bytes.
        assert_eq!(catalog_consumer::SERVICE, "catalog-consumer");
        let value = serde_json::to_value(manifest()).unwrap();
        let declared: Vec<_> = value["capabilities"]["provides"]
            .as_array()
            .unwrap()
            .iter()
            .chain(value["capabilities"]["requires"].as_array().unwrap())
            .map(|v| v.as_str().unwrap())
            .collect();
        assert!(declared.contains(&BIND_NO_PROJECT_CAPABILITY));
        let checked = [
            sessions::ORCHESTRATOR_CAPABILITY,
            sessions::HOST_CAPABILITY,
            cortexkit_role_agent_data::PROVIDES,
            participant_discovery::END_ACCOUNT_WAIT_CAPABILITY,
            participant_discovery::AGENT_DATA_CAUSES_CAPABILITY,
            relocate_root::PROJECT_FOLDER_FOLLOW_CAPABILITY,
            consent::CARD_PICKS_CAPABILITY,
            consent::CARD_APPLIES_TO_CAPABILITY,
            consent::CARD_CHECK_SETTING_CAPABILITY,
        ];
        for name in declared
            .into_iter()
            .chain(checked)
            .chain(catalog_consumer::CAPABILITIES.iter().copied())
        {
            assert!(
                subc_protocol::manifest::is_valid_capability_identifier(name),
                "invalid daemon capability: {name}"
            );
        }
        assert_eq!(
            catalog_consumer::CAPABILITIES,
            &[
                "ck-catalog-consumer-skill/v1",
                "ck-catalog-consumer-persona/v1",
                "ck-catalog-consumer-flow/v1",
                "ck-catalog-consumer-memory-profile/v1",
                "ck-catalog-consumer-role/v1",
                "ck-catalog-consumer-plugin/v1",
                "ck-catalog-consumer-ability/v1",
            ]
        );
        for (name, kind) in catalog_consumer::CAPABILITIES.iter().zip([
            entorhinal_catalog::Kind::Skill,
            entorhinal_catalog::Kind::Persona,
            entorhinal_catalog::Kind::Flow,
            entorhinal_catalog::Kind::MemoryProfile,
            entorhinal_catalog::Kind::Role,
            entorhinal_catalog::Kind::Plugin,
            entorhinal_catalog::Kind::Ability,
        ]) {
            assert_eq!(catalog_consumer::parse_kind(name), Some(kind));
        }
        assert_eq!(catalog_consumer::parse_kind("ck-catalog-consumer/v1"), None);
        assert_eq!(
            catalog_consumer::parse_kind("ck-catalog-consumer-skill/v10"),
            None
        );
    }

    #[test]
    fn version_probe_is_not_a_subc_connection_attempt() {
        assert_eq!(env!("CARGO_PKG_NAME"), "entorhinal-module");
        assert_eq!(
            subc_protocol::session::MODULE_CONTROL_OP_HEALTH_CHECK,
            "health.check"
        );
    }
}

#[cfg(test)]
mod startup_tests {
    use super::*;

    const EXPECTED_CATALOG: &str = concat!(
        "{\n",
        "  \"schema_version\": 1,\n",
        "  \"module_id\": \"entorhinal\",\n",
        "  \"entries\": [\n",
        "    {\n",
        "      \"entry_id\": \"entorhinal/store\",\n",
        "      \"class\": \"",
        "portable",
        "\",\n",
        "      \"mechanism\": \"page-db\",\n",
        "      \"path\": \"store.db\",\n",
        "      \"writer_interaction\": \"read-transaction-live\"\n",
        "    }\n",
        "  ]\n",
        "}\n",
    );

    fn ack(storage: Option<Value>) -> ModuleHelloAckBody {
        ModuleHelloAckBody {
            negotiated_ver: 1,
            subc_ops: vec![],
            subc_capabilities: vec![],
            storage,
            machine_id: None,
            resume_token: None,
        }
    }

    #[test]
    fn descriptor_missing_is_a_refusal() {
        assert!(descriptor_from_ack(&ack(None))
            .unwrap_err()
            .starts_with("storage_descriptor_missing"));
    }

    #[test]
    fn descriptor_invalid_is_a_refusal() {
        assert!(descriptor_from_ack(&ack(Some(json!(42))))
            .unwrap_err()
            .starts_with("storage_descriptor_invalid"));
    }

    #[test]
    fn module_runtime_runs_async_and_blocking_work() {
        // The module's runtime builder carries the thread-protection hook, so
        // driving both a worker and a blocking-pool thread through it proves
        // the hook is installed on the paths the module serves on. The call
        // itself is a no-op on Linux and macOS; the real check is the Windows
        // CI job, where a thread that failed to protect would end the process.
        let runtime = build_module_runtime().expect("build module runtime");
        runtime.block_on(async {
            let async_answer = tokio::spawn(async { 40 + 2 })
                .await
                .expect("join async task");
            assert_eq!(async_answer, 42);
            let blocking_answer = tokio::task::spawn_blocking(|| 40 + 2)
                .await
                .expect("join blocking task");
            assert_eq!(blocking_answer, 42);
        });
    }

    #[tokio::test]
    async fn startup_writes_canonical_engram_catalog() {
        let (dir, descriptor) = tests::scratch_descriptor("engram-catalog-first-start");
        let handler = ProjectsHandler::new().unwrap();

        handler.on_hello_ack(&tests::hello_ack(&descriptor)).await;

        let path = dir.join("engram-catalog.json");
        assert_eq!(std::fs::read(&path).unwrap(), EXPECTED_CATALOG.as_bytes());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        tests::stop_store_tasks(&handler).await;
        drop(handler);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn startup_keeps_identical_engram_catalog_inode() {
        use std::os::unix::fs::MetadataExt;

        let (dir, descriptor) = tests::scratch_descriptor("engram-catalog-identical");
        let first = ProjectsHandler::new().unwrap();
        first.on_hello_ack(&tests::hello_ack(&descriptor)).await;
        let path = dir.join("engram-catalog.json");
        let first_inode = std::fs::metadata(&path).unwrap().ino();
        tests::stop_store_tasks(&first).await;
        drop(first);

        let second = ProjectsHandler::new().unwrap();
        second.on_hello_ack(&tests::hello_ack(&descriptor)).await;

        assert_eq!(std::fs::metadata(&path).unwrap().ino(), first_inode);
        assert_eq!(std::fs::read(&path).unwrap(), EXPECTED_CATALOG.as_bytes());
        tests::stop_store_tasks(&second).await;
        drop(second);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn startup_replaces_noncanonical_engram_catalog() {
        let (dir, descriptor) = tests::scratch_descriptor("engram-catalog-replace");
        let path = dir.join("engram-catalog.json");
        std::fs::write(&path, r#"{"schema_version":1,"module_id":"entorhinal"}"#).unwrap();
        let handler = ProjectsHandler::new().unwrap();

        handler.on_hello_ack(&tests::hello_ack(&descriptor)).await;

        assert_eq!(std::fs::read(&path).unwrap(), EXPECTED_CATALOG.as_bytes());
        tests::stop_store_tasks(&handler).await;
        drop(handler);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn failed_catalog_write_warns_and_enumerate_still_serves() {
        struct Warnings(Arc<Mutex<Vec<String>>>);
        impl tracing::Subscriber for Warnings {
            fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
                true
            }
            fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
                tracing::span::Id::from_u64(1)
            }
            fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
            fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
            fn event(&self, event: &tracing::Event<'_>) {
                struct Fields(String);
                impl tracing::field::Visit for Fields {
                    fn record_debug(
                        &mut self,
                        field: &tracing::field::Field,
                        value: &dyn std::fmt::Debug,
                    ) {
                        self.0.push_str(&format!("{}={value:?};", field.name()));
                    }
                }
                if *event.metadata().level() == tracing::Level::WARN {
                    let mut fields = Fields(String::new());
                    event.record(&mut fields);
                    self.0.lock().unwrap().push(fields.0);
                }
            }
            fn enter(&self, _: &tracing::span::Id) {}
            fn exit(&self, _: &tracing::span::Id) {}
        }

        let (dir, descriptor) = tests::scratch_descriptor("engram-catalog-unwritable");
        let path = dir.join("engram-catalog.json");
        std::fs::create_dir(&path).unwrap();
        let warnings = Arc::new(Mutex::new(Vec::new()));
        let _subscriber = tracing::subscriber::set_default(Warnings(warnings.clone()));
        let handler = ProjectsHandler::new().unwrap();

        handler.on_hello_ack(&tests::hello_ack(&descriptor)).await;

        let warning = {
            let warnings = warnings.lock().unwrap();
            warnings
                .iter()
                .find(|warning| warning.contains(&path.to_string_lossy().to_string()))
                .cloned()
                .expect("catalog write failure should be logged with its path")
        };
        // The warning carries the OS error on every platform. Unix names
        // reading a directory as a file EISDIR; Windows answers "Access is
        // denied", so the wording is only checked on Unix.
        assert!(
            warning.contains("error="),
            "warning should carry the error: {warning}"
        );
        #[cfg(unix)]
        assert!(
            warning.contains("Is a directory") || warning.contains("IsADirectory"),
            "warning should name the operating-system error: {warning}"
        );
        assert_eq!(handler.health().await.status, HealthStatus::Ok);
        let response = handler
            .execute(
                WireRequest {
                    method: "enumerate".into(),
                    params: json!({}),
                },
                (0, 0),
            )
            .unwrap();
        let response: Value = serde_json::from_slice(&response).unwrap();
        assert_eq!(response["result"]["projects"], json!([]));

        tests::stop_store_tasks(&handler).await;
        drop(handler);
        drop(_subscriber);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn missing_descriptor_signals_without_opening_a_store() {
        let (dir, _) = tests::scratch_descriptor("missing-descriptor");
        let handler = ProjectsHandler::new().unwrap();
        handler.on_hello_ack(&ack(None)).await;
        assert!(handler
            .startup_refusal()
            .unwrap()
            .starts_with("storage_descriptor_missing"));
        tokio::time::timeout(
            Duration::from_millis(200),
            handler.hello_refusal.signal.notified(),
        )
        .await
        .expect("hello refusal must signal the serving task");
        assert!(handler.store.lock().unwrap().is_none());
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn serve_returns_the_refusal_or_the_serve_result() {
        let refusal = HelloRefusal::default();
        *refusal.error.lock().unwrap() = Some("storage_descriptor_missing: test".into());
        refusal.signal.notify_one();
        let result = tokio::time::timeout(
            Duration::from_millis(200),
            serve_until_refused(std::future::pending::<Result<(), String>>(), &refusal),
        )
        .await
        .expect("refusal must cancel a pending server");
        assert_eq!(result.unwrap_err(), "storage_descriptor_missing: test");
        let no_refusal = HelloRefusal::default();
        assert_eq!(
            serve_until_refused(std::future::ready(Ok::<(), String>(())), &no_refusal).await,
            Ok(())
        );
        assert_eq!(
            serve_until_refused(
                std::future::ready(Err::<(), _>("serve failed")),
                &no_refusal
            )
            .await,
            Err("serve failed".into())
        );
    }

    #[tokio::test]
    async fn bare_served_handler_refuses_requests_after_hello() {
        use subc_client_rs::test_support::{ModuleHarness, OperatorAnswer};
        let handler = ProjectsHandler::new().unwrap();
        let store = handler.store.clone();
        let health = handler.health.clone();
        let refusal = handler.hello_refusal.clone();
        let mut module =
            ModuleHarness::start(move |_| handler, std::iter::empty::<OperatorAnswer>()).await;
        assert!(refusal
            .error
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .starts_with("storage_descriptor_missing"));
        assert!(store.lock().unwrap().is_none());
        let route = module
            .bind_route(
                RouteBindRequest::new(
                    RouteHandle::detached(1, 1),
                    subc_protocol::RouteTarget::ManagementSurface {
                        module_id: MODULE_ID.into(),
                    },
                    subc_protocol::BindIdentity::new("test", "operator"),
                )
                .with_principal(Principal::Direct),
            )
            .await;
        let corr = module
            .send_request(
                route,
                serde_json::to_vec(&json!({"method":"enumerate","params":{}})).unwrap(),
            )
            .await;
        let frame = tokio::time::timeout(Duration::from_secs(2), module.read_reply(route, corr))
            .await
            .expect("a refused store must reply promptly");
        let body: Value = serde_json::from_slice(&frame.body).unwrap();
        assert_eq!(body["code"], "store_unavailable");
        assert!(store.lock().unwrap().is_none());
        assert_eq!(health.store_unavailable.load(Ordering::Relaxed), 1);
        assert_eq!(health.latency.enumerate.count.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn module_exit_reports_the_error_and_failure() {
        let mut output = Vec::new();
        assert_eq!(
            report_module_exit("storage_descriptor_missing: test", &mut output),
            std::process::ExitCode::FAILURE
        );
        assert_eq!(
            String::from_utf8(output).unwrap(),
            "ck-entorhinal: module exited: storage_descriptor_missing: test\n"
        );
    }

    #[test]
    fn non_unicode_arguments_are_usage_refusals() {
        #[cfg(unix)]
        let invalid = {
            use std::os::unix::ffi::OsStringExt;
            std::ffi::OsString::from_vec(vec![0xff])
        };
        #[cfg(windows)]
        let invalid = {
            use std::os::windows::ffi::OsStringExt;
            std::ffi::OsString::from_wide(&[0xd800])
        };
        for args in [vec![invalid.clone()], vec!["ck-projects".into(), invalid]] {
            assert_eq!(unicode_arguments(args).unwrap_err(), "argument_not_unicode");
        }
        assert_eq!(
            unicode_arguments(["ck-projects".into(), "list".into()]).unwrap(),
            ["ck-projects", "list"]
        );
    }
}
