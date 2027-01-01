//! Operator-approved, machine-local jobs that create one checkout.
mod git;
#[cfg(test)]
mod tests;

use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU8, Ordering},
        Arc, Mutex, Weak,
    },
    time::Duration,
};

use cortexkit_claustrum_client::{
    ClaustrumCredentialResolver, CredentialErrorClass, CredentialResolverError, Secret,
};
use entorhinal_core::{
    file_id,
    project_folder::{Destination, NewJob, Registration, State, Status, Unfinished, WaitingFor},
    RegistryStore, RootKey,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_protocol::Principal;
use tokio::{
    sync::{watch, OnceCell, Semaphore},
    time::{timeout_at, Instant},
};
use tokio_util::sync::CancellationToken;

use crate::{
    agent_ops::{ConfirmationGuard, OperatorConfirmError},
    encode_result, invalid_params,
    move_driver::SqlOperations,
    principal_label, HandlerError, ProjectsHandler, RouteAdmission, RouteKey,
};

pub(super) const ADD: &str = "project.folder_add";
pub(super) const JOB: &str = "project.folder_job";
pub(super) const WATCH: &str = "project.folder_jobs_watch";
pub(super) const CANCEL: &str = "project.folder_cancel";

const SQL_BUDGET: Duration = Duration::from_secs(8);
const REGISTRATION_BUDGET: Duration = Duration::from_secs(30 * 60);
const REGISTRATION_DELAYS: [u64; 3] = [2, 5, 15];
/// Waits between attempts to delete an unfinished checkout. A process that is
/// just exiting can still hold a file in it; later than this, the folder is
/// left for the person instead of keeping the job unfinished.
const CLEANUP_RETRIES: [Duration; 3] = [
    Duration::from_millis(100),
    Duration::from_millis(300),
    Duration::from_millis(1000),
];
const PREPARING: u8 = 0;
const CANCELLING: u8 = 1;
const REGISTERING: u8 = 2;

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Request {
    request_key: String,
    name: String,
    source: Source,
    workspace_id: Option<String>,
    project: Option<Project>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Project {
    project_id: String,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Source {
    Empty,
    Github {
        installation_id: u64,
        repository: String,
    },
    Url {
        url: String,
    },
}

impl Source {
    fn url(&self) -> Option<String> {
        match self {
            Self::Empty => None,
            Self::Github { repository, .. } => Some(format!("https://github.com/{repository}")),
            Self::Url { url } => Some(url.clone()),
        }
    }

    fn description(&self) -> String {
        use entorhinal_core::prompt_text::escape_untrusted as escape;
        match self {
            Self::Empty => "empty folder".into(),
            Self::Github { repository, .. } => format!("GitHub repository {}", escape(repository)),
            Self::Url { url } => format!("public URL {}", escape(url)),
        }
    }
}

#[test]
fn prompt_text_project_folder_creation_escapes_source_description() {
    for path in ["/path", r"C:\work\repo"] {
        entorhinal_core::prompt_text::fixtures::assert_prompt(
            &format!(
                r#"Create and approve project folder:"{path}" from public URL https://example.test/Sample Name"#
            ),
            |name| {
                let source = Source::Url {
                    url: format!("https://example.test/{name}"),
                };
                folder_creation_summary(path, &source, "").unwrap()
            },
        );
    }
}

fn folder_creation_summary(path: &str, source: &Source, suffix: &str) -> Option<String> {
    entorhinal_core::folder_approval::folder_summary(
        "Create and approve project folder:",
        path,
        &format!(" from {}{suffix}", source.description()),
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct JobRequest {
    job_id: String,
}

fn valid_name(name: &str) -> bool {
    let stem = name
        .split('.')
        .next()
        .unwrap_or_default()
        .trim_end_matches(' ')
        .to_ascii_uppercase();
    let numbered_device = stem
        .strip_prefix("COM")
        .or_else(|| stem.strip_prefix("LPT"))
        .is_some_and(|number| {
            matches!(
                number,
                "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
            )
        });
    !name.is_empty()
        && name.len() <= 255
        && !name.ends_with(['.', ' '])
        && !name
            .chars()
            .any(|c| c.is_control() || "<>:\"/\\|?*".contains(c))
        && !matches!(
            stem.as_str(),
            "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
        )
        && !numbered_device
}

fn valid_repository(repository: &str) -> bool {
    repository.split_once('/').is_some_and(|(owner, repo)| {
        !owner.is_empty()
            && !repo.is_empty()
            && !matches!(repo, "." | "..")
            && owner
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'-')
            && repo
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c))
    })
}

fn public_url(url: &str) -> Option<reqwest::Url> {
    let raw = url.strip_prefix("https://")?;
    if raw.split(['/', '?', '#']).next()?.contains('@')
        || url
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || c == '\\')
    {
        return None;
    }
    let parsed = reqwest::Url::parse(url).ok()?;
    (parsed.host_str().is_some() && parsed.username().is_empty() && parsed.password().is_none())
        .then_some(parsed)
}

impl Request {
    fn validate(&self) -> Result<RootKey, HandlerError> {
        if self.request_key.trim().is_empty() || self.request_key.len() > 512 {
            return Err(HandlerError::new(
                "invalid_params",
                "request_key must be nonempty and at most 512 bytes",
            ));
        }
        if !valid_name(&self.name) {
            return Err(HandlerError::new(
                "invalid_params",
                "name must be a valid folder name on every supported computer",
            ));
        }
        match &self.source {
            Source::Empty => {}
            Source::Github {
                installation_id,
                repository,
            } => {
                if *installation_id == 0 || !valid_repository(repository) || repository.len() > 150
                {
                    return Err(HandlerError::new(
                        "invalid_params",
                        "GitHub needs an installation_id and an owner/repository",
                    ));
                }
            }
            Source::Url { url } => {
                if public_url(url).is_none() || url.len() > 2048 {
                    return Err(HandlerError::new(
                        "invalid_params",
                        "use a public https:// URL without user information",
                    ));
                }
            }
        }
        Ok(entorhinal_core::project_folder::source_key(
            self.source.url().as_deref(),
            &self.name,
        ))
    }

    fn project_id(&self) -> Option<&str> {
        self.project
            .as_ref()
            .map(|project| project.project_id.as_str())
    }
}

#[async_trait::async_trait]
trait InstallationTokens: Send + Sync {
    async fn mint(
        &self,
        installation_id: u64,
        repository: &str,
    ) -> Result<Secret<String>, HandlerError>;
}

struct Vault {
    connector: crate::log_client::SubcConnector,
    resolver: OnceCell<ClaustrumCredentialResolver>,
}

#[async_trait::async_trait]
impl InstallationTokens for Vault {
    async fn mint(
        &self,
        installation_id: u64,
        repository: &str,
    ) -> Result<Secret<String>, HandlerError> {
        let resolver = self
            .resolver
            .get_or_try_init(|| async {
                self.connector
                    .consumer()
                    .await
                    .map(ClaustrumCredentialResolver::with_consumer)
                    .map_err(|_| github_unavailable())
            })
            .await?;
        resolver
            .installation_token(installation_id, repository)
            .await
            .map(|minted| minted.token)
            .map_err(installation_token_refusal)
    }
}

fn github_unavailable() -> HandlerError {
    HandlerError::new(
        "github_unavailable",
        "GitHub installation tokens are not available on this computer",
    )
}

fn installation_token_refusal(error: CredentialResolverError) -> HandlerError {
    // Job failures are saved to disk. Use local messages rather than recording
    // text from the vault or the daemon.
    if error.is_transport() || error.class == CredentialErrorClass::Unclassified {
        return github_unavailable();
    }
    let retry_after_ms = error.retry_after_ms();
    let mut refusal = match error.code() {
        "github_unavailable" | "route_busy" => github_unavailable(),
        "account_sign_in_required" => HandlerError::new(
            "account_sign_in_required",
            "sign in to your account before cloning from GitHub",
        ),
        "rate_limited" => {
            HandlerError::new("rate_limited", "GitHub limited installation token requests")
        }
        code @ ("invalid_request"
        | "installation_not_bound"
        | "account_inactive"
        | "repository_not_in_installation"
        | "permission_not_accepted"
        | "installation_suspended"
        | "step_up_required"
        | "scope_mismatch"
        | "store_error"
        | "not_found") => HandlerError::new(
            code,
            "the Credential Vault refused the GitHub installation token",
        ),
        _ if error.class == CredentialErrorClass::InvalidResponse => HandlerError::new(
            "invalid_reply",
            "the Credential Vault returned an invalid installation token reply",
        ),
        _ => HandlerError::new(
            "vault_refused",
            "the Credential Vault refused the GitHub installation token",
        ),
    };
    if let Some(delay) = retry_after_ms {
        refusal.message = format!("{}; try again after {delay} milliseconds", refusal.message);
        refusal.detail = Some(json!({"retry_after_ms": delay}));
    }
    refusal
}

pub(super) struct Folders {
    ready: OnceCell<()>,
    sql: Arc<SqlOperations>,
    changes: watch::Sender<u64>,
    submissions: Semaphore,
    active: Mutex<HashMap<String, Arc<Control>>>,
    stop: CancellationToken,
    pending_hub: tokio::sync::Notify,
    unsettled_checkpoints: Mutex<HashSet<String>>,
    recovery_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    settlement_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    git: git::Git,
    tokens: Arc<dyn InstallationTokens>,
    #[cfg(test)]
    registration_gate: OnceCell<tests::RegistrationGate>,
    #[cfg(test)]
    recovery_sql_gate: Mutex<Option<tests::RecoverySqlGate>>,
    /// How many more times deleting an unfinished checkout fails.
    #[cfg(test)]
    cleanup_failures: std::sync::atomic::AtomicUsize,
}

impl Default for Folders {
    fn default() -> Self {
        Self {
            ready: OnceCell::new(),
            sql: Arc::default(),
            changes: watch::channel(0).0,
            submissions: Semaphore::new(1),
            active: Mutex::default(),
            stop: CancellationToken::new(),
            pending_hub: tokio::sync::Notify::new(),
            unsettled_checkpoints: Mutex::default(),
            recovery_task: Mutex::default(),
            settlement_task: Mutex::default(),
            git: git::Git::default(),
            tokens: Arc::new(Vault {
                connector: crate::log_client::SubcConnector::from_args(std::env::args_os().skip(1)),
                resolver: OnceCell::new(),
            }),
            #[cfg(test)]
            registration_gate: OnceCell::new(),
            #[cfg(test)]
            recovery_sql_gate: Mutex::default(),
            #[cfg(test)]
            cleanup_failures: Default::default(),
        }
    }
}

#[derive(Default)]
struct Control {
    phase: AtomicU8,
    cancel: CancellationToken,
    settled: CancellationToken,
}

impl Control {
    fn cancel(&self) -> bool {
        if self
            .phase
            .compare_exchange(PREPARING, CANCELLING, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            self.cancel.cancel();
        }
        self.phase.load(Ordering::Acquire) == CANCELLING
    }

    fn register(&self) -> bool {
        self.phase
            .compare_exchange(PREPARING, REGISTERING, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    fn allow_cancel_between_attempts(&self) {
        // Only the registration worker can leave this phase. Cancel cannot
        // succeed while a write may still take effect.
        self.phase.store(PREPARING, Ordering::Release);
    }
}

type StoreSlot = Mutex<Option<RegistryStore>>;

#[derive(Clone)]
struct Work {
    folders: Arc<Folders>,
    store: Weak<StoreSlot>,
}

impl Work {
    async fn sql<T: Send + 'static>(
        &self,
        deadline: Instant,
        operation: impl FnOnce(&RegistryStore) -> Result<T, HandlerError> + Send + 'static,
    ) -> Result<T, HandlerError> {
        let slot = self.store.clone();
        let worker = tokio::task::spawn_blocking(self.folders.sql.tracked(move || {
            if Instant::now() >= deadline {
                return Err(sql_timeout());
            }
            let slot = slot
                .upgrade()
                .ok_or_else(crate::hub_write::store_unavailable)?;
            let store = slot
                .lock()
                .unwrap()
                .clone()
                .ok_or_else(crate::hub_write::store_unavailable)?;
            operation(&store)
        }));
        timeout_at(deadline, worker)
            .await
            .map_err(|_| sql_timeout())?
            .map_err(|error| HandlerError::new("storage_error", error.to_string()))?
    }

    async fn checkpoint(
        &self,
        status: &Status,
        checkout_file_id: Option<String>,
    ) -> Result<(), HandlerError> {
        self.save(status, checkout_file_id, false).await
    }

    async fn save(
        &self,
        status: &Status,
        checkout_file_id: Option<String>,
        awaiting_hub: bool,
    ) -> Result<(), HandlerError> {
        let status = status.clone();
        self.sql(Instant::now() + SQL_BUDGET, move |store| {
            Ok(store.checkpoint_project_folder_job(
                &status,
                checkout_file_id.as_deref(),
                awaiting_hub,
            )?)
        })
        .await?;
        self.folders.changed();
        if awaiting_hub {
            self.folders.pending_hub.notify_one();
        }
        Ok(())
    }
}

fn sql_timeout() -> HandlerError {
    HandlerError::new(
        "folder_job_timeout",
        "project folder storage deadline expired; retry to read the job",
    )
}

impl Folders {
    fn changed(&self) {
        self.changes.send_modify(|seq| *seq = seq.wrapping_add(1));
    }

    pub(super) fn subscribe(&self) -> watch::Receiver<u64> {
        self.changes.subscribe()
    }

    pub(super) async fn stop(&self) {
        self.stop.cancel();
        let active = self
            .active
            .lock()
            .unwrap()
            .values()
            .cloned()
            .collect::<Vec<_>>();
        for job in &active {
            job.cancel();
        }
        for job in active {
            job.settled.cancelled().await;
        }
        // Recovery can submit more SQL and start the settlement worker. Join it
        // before taking that worker's handle or waiting for the SQL queue to empty.
        let recovery = self.recovery_task.lock().unwrap().take();
        if let Some(task) = recovery {
            let _ = task.await;
        }
        let settlement = self.settlement_task.lock().unwrap().take();
        if let Some(task) = settlement {
            let _ = task.await;
        }
        self.sql.wait().await;
    }
}

pub(super) fn admit(admission: &RouteAdmission) -> Result<(), HandlerError> {
    if admission.flow_id.is_some() {
        return Err(HandlerError::new(
            "flow_scope_not_admitted",
            "project folder jobs are not admitted on flow routes",
        ));
    }
    if (admission.principal == Some(Principal::Direct) && admission.is_unscoped_local())
        || (admission.paired_app_device().is_some() && admission.claim_scope().is_none())
    {
        return Ok(());
    }
    Err(HandlerError::new(
        "caller_forbidden",
        "project folder jobs require an unclaimed Direct or paired desktop route",
    ))
}

struct Plan {
    request: Request,
    key: RootKey,
    destination: Destination,
    principal: String,
}

impl Plan {
    fn target(&self) -> PathBuf {
        Path::new(&self.destination.root).join(&self.request.name)
    }

    fn recheck(&self, store: &RegistryStore) -> Result<(), HandlerError> {
        store.recheck_project_folder_destination(
            &self.destination,
            self.request.project_id(),
            &self.key,
        )?;
        Ok(())
    }
}

fn stale() -> HandlerError {
    HandlerError::new(
        "operator_approval_stale",
        "the workspace folder or project changed after confirmation",
    )
}

fn target_removed(error: &HandlerError) -> bool {
    matches!(error.code.as_str(), "project_not_found" | "not_found")
}

fn existing(path: &Path) -> Result<(), HandlerError> {
    match path.symlink_metadata() {
        Ok(_) => Err(folder_exists()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(git::io_error(error)),
    }
}

fn folder_exists() -> HandlerError {
    HandlerError::new(
        "folder_exists",
        "the destination already exists; choose a different folder name",
    )
}

fn job_not_found() -> HandlerError {
    HandlerError::new(
        "job_not_found",
        "no such project folder job on this computer",
    )
}

fn staging(parent: &Path, id: &str) -> PathBuf {
    parent.join(format!(".ck-clone-{id}"))
}

impl Work {
    async fn recover(&self) -> Result<(), HandlerError> {
        self.folders
            .ready
            .get_or_try_init(|| async {
                #[cfg(test)]
                let gate = self.folders.recovery_sql_gate.lock().unwrap().take();
                let jobs = self
                    .sql(Instant::now() + SQL_BUDGET, move |store| {
                        #[cfg(test)]
                        if let Some(gate) = gate {
                            gate.pause();
                        }
                        Ok(store.unfinished_project_folders()?)
                    })
                    .await?;
                let mut unrecovered = HashSet::new();
                for job in jobs {
                    let id = job.status.job_id.clone();
                    if let Err(error) = self.recover_job(job).await {
                        tracing::warn!(target: "store", job = %id, code = %error.code, "could not recover an interrupted project folder job yet");
                        unrecovered.insert(id);
                    }
                }
                if !unrecovered.is_empty() {
                    self.folders.pending_hub.notify_one();
                }
                let work = self.clone();
                *self.folders.settlement_task.lock().unwrap() =
                    Some(tokio::spawn(work.follow_hub(unrecovered)));
                Ok::<_, HandlerError>(())
            })
            .await?;
        Ok(())
    }

    /// Settle one job a previous process left unfinished, or save it as
    /// waiting for the hub when its registration may still land.
    async fn recover_job(&self, mut job: Unfinished) -> Result<(), HandlerError> {
        let parent = PathBuf::from(&job.parent);
        let stage = staging(&parent, &job.status.job_id);
        let target = parent.join(&job.name);
        let finished_checkout = job.status.state == State::Registering;
        if finished_checkout || job.awaiting_hub {
            match self
                .registration_outcome(&job.status.job_id, &target, job.target_project_id.is_some())
                .await?
            {
                RegistrationOutcome::Done(project) => {
                    return self.done(job.status, project, &target).await;
                }
                RegistrationOutcome::Refused(error) => {
                    return self.refused_pending(job.status, &target, error).await;
                }
                RegistrationOutcome::Pending => return self.wait_for_hub(job.status).await,
                RegistrationOutcome::Missing => {}
            }
        }
        let mut left = None;
        if let Some(id) = job.checkout_file_id.clone() {
            if finished_checkout || job.awaiting_hub {
                let expected_parent = job.parent_file_id;
                left = disk(move || {
                    if file_id(&parent).as_deref() != Some(&expected_parent) {
                        return Ok(None);
                    }
                    let path = if file_id(&target).as_deref() == Some(&id) {
                        target
                    } else if file_id(&stage).as_deref() != Some(&id) {
                        return Ok(None);
                    } else if rename_exclusive(&stage, &target).is_ok() {
                        target
                    } else {
                        // Never overwrite another folder to make the checkout visible.
                        stage
                    };
                    Ok(Some((path, "the folder was left at")))
                })
                .await?;
            } else if disk(move || {
                Ok(file_id(&parent).as_deref() == Some(job.parent_file_id.as_str()))
            })
            .await?
            {
                if let Err(error) = self.remove_checkout(&stage, &id).await {
                    tracing::warn!(target: "store", code = %error.code, "could not clean up project folder job");
                    left = Some((
                        stage,
                        "its unfinished folder could not be deleted and was left at",
                    ));
                }
            }
        }
        job.status.state = State::Failed;
        job.status.waiting_for = None;
        job.status.reason = Some("interrupted".into());
        job.status.message = Some(match left {
            Some((path, note)) => {
                let location = path.to_string_lossy().into_owned();
                let message = format!("folder creation was interrupted; {note} {location}");
                job.status.path = Some(location);
                message
            }
            None => "folder creation was interrupted; start a new job to retry".into(),
        });
        self.checkpoint(&job.status, None).await
    }

    async fn wait_for_hub(&self, mut status: Status) -> Result<(), HandlerError> {
        // The write can still register the checkout. Do not report a final
        // outcome or let cancellation succeed until we know what it did.
        status.state = State::Registering;
        status.waiting_for = None;
        status.reason = Some("hub_write_unsettled".into());
        status.message =
            Some("the folder was created; its hub registration has not settled".into());
        self.save(&status, None, true).await
    }

    async fn hand_off_registration(&self, status: &Status) {
        if let Err(error) = self.wait_for_hub(status.clone()).await {
            tracing::warn!(target: "store", code = %error.code, "could not record unsettled project folder registration");
            self.folders
                .unsettled_checkpoints
                .lock()
                .unwrap()
                .insert(status.job_id.clone());
            self.folders.pending_hub.notify_one();
        }
    }

    async fn done(
        &self,
        mut status: Status,
        project: String,
        path: &Path,
    ) -> Result<(), HandlerError> {
        status.state = State::Done;
        status.project_id = Some(project);
        status.path = Some(path.to_string_lossy().into_owned());
        status.reason = None;
        status.message = None;
        status.waiting_for = None;
        self.checkpoint(&status, None).await
    }

    async fn registration_outcome(
        &self,
        job: &str,
        path: &Path,
        existing_project: bool,
    ) -> Result<RegistrationOutcome, HandlerError> {
        let lookup = path.to_string_lossy().into_owned();
        let key = registration_key(job);
        self.sql(Instant::now() + SQL_BUDGET, move |store| {
            let attempt = store.hub_attempt(&key)?;
            // One transaction applies the registration here and saves its
            // reply. So once the reply is there, a later read that finds no
            // owner for the path means the project has been removed since.
            let mut applied = applied_registration(store, &key, attempt.as_ref())?;
            if applied.is_none() && attempt.is_none() {
                let op = if existing_project {
                    "add_root"
                } else {
                    "register"
                };
                if let Some(reply) = store.shared_request_cache(op, Some(&key))? {
                    applied = Some(registration_reply(&reply)?);
                }
            }
            if let Some(result) = applied {
                return Ok(match result {
                    Err(error) => RegistrationOutcome::Refused(error),
                    Ok(project_id) => match store.project_folder_registered_path(&lookup)? {
                        Some(owner) if project_id.is_none_or(|id| id == owner) => {
                            RegistrationOutcome::Done(owner)
                        }
                        _ => RegistrationOutcome::Refused(removed_after_registration()),
                    },
                });
            }
            let Some(attempt) = attempt else {
                return Ok(RegistrationOutcome::Missing);
            };
            Ok(match attempt.outcome.map(crate::hub_write::reply) {
                Some(Err(error))
                    if error.code != "hub_write_unsettled" && error.code != "storage_error" =>
                {
                    RegistrationOutcome::Refused(error)
                }
                _ => RegistrationOutcome::Pending,
            })
        })
        .await
    }

    /// Settle the jobs waiting for the hub, and retry the `unrecovered` ones
    /// that startup could not settle.
    async fn follow_hub(self, mut unrecovered: HashSet<String>) {
        let mut failing = HashSet::new();
        loop {
            tokio::select! {
                biased;
                _ = self.folders.stop.cancelled() => return,
                _ = self.folders.pending_hub.notified() => {},
            }
            loop {
                if self.store.strong_count() == 0 {
                    return;
                }
                match self
                    .refresh_pending_hub(&mut unrecovered, &mut failing)
                    .await
                {
                    Ok(false) => break,
                    Ok(true) => {}
                    Err(error) => {
                        tracing::warn!(target: "store", code = %error.code, "could not read pending project folder registrations")
                    }
                }
                tokio::select! {
                    _ = self.folders.stop.cancelled() => return,
                    _ = tokio::time::sleep(Duration::from_secs(2)) => {},
                }
            }
        }
    }

    /// Look once at every unsettled job and return whether any is left. One
    /// that fails stays pending and never holds up the others; `failing`
    /// remembers it, so a lasting failure is logged once.
    async fn refresh_pending_hub(
        &self,
        unrecovered: &mut HashSet<String>,
        failing: &mut HashSet<String>,
    ) -> Result<bool, HandlerError> {
        unrecovered.extend(self.folders.unsettled_checkpoints.lock().unwrap().drain());
        let jobs = self
            .sql(Instant::now() + SQL_BUDGET, |store| {
                Ok(store.unfinished_project_folders()?)
            })
            .await?;
        let mut pending = false;
        for job in jobs {
            let id = job.status.job_id.clone();
            let settled = if unrecovered.contains(&id) {
                // Recovery can hand the job to the hub instead of finishing
                // it. Saving that wakes this task for another pass.
                self.recover_job(job).await.map(|()| {
                    unrecovered.remove(&id);
                    true
                })
            } else if job.awaiting_hub {
                self.settle_awaiting(job).await
            } else {
                continue;
            };
            match settled {
                Ok(settled) => {
                    failing.remove(&id);
                    pending |= !settled;
                }
                Err(error) => {
                    pending = true;
                    if failing.insert(id.clone()) {
                        tracing::warn!(target: "store", job = %id, code = %error.code, "could not settle a project folder job; retrying");
                    }
                }
            }
        }
        Ok(pending)
    }

    /// Whether the job's registration has an outcome, which is then saved.
    async fn settle_awaiting(&self, job: Unfinished) -> Result<bool, HandlerError> {
        let path = Path::new(&job.parent).join(&job.name);
        match self
            .registration_outcome(&job.status.job_id, &path, job.target_project_id.is_some())
            .await?
        {
            RegistrationOutcome::Done(project) => self.done(job.status, project, &path).await?,
            RegistrationOutcome::Refused(error) => {
                self.refused_pending(job.status, &path, error).await?
            }
            RegistrationOutcome::Pending => return Ok(false),
            RegistrationOutcome::Missing => self.recover_job(job).await?,
        }
        Ok(true)
    }

    /// Settles a refused job without deleting its folder. The folder may have
    /// been visible for a long time, so it can hold files the user added.
    async fn refused_pending(
        &self,
        mut status: Status,
        path: &Path,
        error: HandlerError,
    ) -> Result<(), HandlerError> {
        let location = path.to_string_lossy().into_owned();
        status.state = State::Failed;
        status.waiting_for = None;
        status.reason = Some(error.code);
        status.message = Some(format!(
            "{}. The folder was left at {location}.",
            error.message.trim_end_matches('.')
        ));
        status.path = Some(location);
        self.checkpoint(&status, None).await
    }
}

enum RegistrationOutcome {
    Missing,
    Pending,
    Done(String),
    Refused(HandlerError),
}

/// What applying a job's hub registration on this computer gave, or `None`
/// while it hasn't been applied. The reply outlives the attempt, whose
/// parameter digest is needed to read it: without the attempt, the refusal of
/// another digest still proves that a reply exists.
fn applied_registration(
    store: &RegistryStore,
    key: &str,
    attempt: Option<&entorhinal_core::hub_store::HubAttempt>,
) -> Result<Option<RegistrationReply>, HandlerError> {
    let digest = attempt.map_or("", |attempt| attempt.write.params_digest.as_str());
    let reply = match store.hub_local_reply(key, digest) {
        Ok(Some(reply)) => reply,
        Ok(None) => return Ok(None),
        Err(entorhinal_core::RegistryError::Domain { code, .. })
            if code == "request_key_conflict" =>
        {
            return Ok(Some(Ok(None)))
        }
        Err(error) => return Err(error.into()),
    };
    registration_reply(&reply).map(Some)
}

type RegistrationReply = Result<Option<String>, HandlerError>;

fn registration_reply(reply: &[u8]) -> Result<RegistrationReply, HandlerError> {
    let reply: Value = serde_json::from_slice(reply)
        .map_err(|error| HandlerError::new("storage_error", error.to_string()))?;
    let refused = &reply["error"];
    Ok(match refused["code"].as_str() {
        Some(code) => {
            let message = refused["message"].as_str().unwrap_or(code);
            Err(HandlerError::new(code, message))
        }
        None => Ok(reply["result"]["projectId"].as_str().map(str::to_owned)),
    })
}

fn removed_after_registration() -> HandlerError {
    HandlerError::new(
        "project_not_found",
        "the project was removed after its folder was registered",
    )
}

pub(super) fn registration_key(id: &str) -> String {
    format!("project.folder_add:{id}")
}

async fn disk<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, HandlerError> + Send + 'static,
) -> Result<T, HandlerError> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| HandlerError::new("clone_failed", error.to_string()))?
}

fn remove_owned(path: &Path, expected: &str) -> Result<(), HandlerError> {
    if path.symlink_metadata().is_ok_and(|entry| entry.is_dir())
        && file_id(path).as_deref() == Some(expected)
    {
        std::fs::remove_dir_all(path).map_err(git::io_error)?;
    }
    Ok(())
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn rename_exclusive(from: &Path, to: &Path) -> std::io::Result<()> {
    use rustix::fs::{renameat_with, RenameFlags, CWD};
    renameat_with(CWD, from, CWD, to, RenameFlags::NOREPLACE).map_err(Into::into)
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
fn rename_exclusive(_: &Path, _: &Path) -> std::io::Result<()> {
    Err(std::io::ErrorKind::Unsupported.into())
}

#[cfg(windows)]
#[allow(unsafe_code)]
fn rename_exclusive(from: &Path, to: &Path) -> std::io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::MoveFileW;
    let wide = |path: &Path| {
        path.as_os_str()
            .encode_wide()
            .chain([0])
            .collect::<Vec<_>>()
    };
    let parent = from
        .parent()
        .expect("a staging checkout has a parent")
        .canonicalize()?;
    let from = wide(&parent.join(from.file_name().expect("a staging checkout has a name")));
    let to = wide(&parent.join(to.file_name().expect("a project folder has a name")));
    // MoveFileW never replaces a destination, including when another process
    // creates it after validation.
    // SAFETY: both buffers are owned, null-terminated UTF-16 paths that live
    // until the call returns, and MoveFileW only reads them.
    if unsafe { MoveFileW(from.as_ptr(), to.as_ptr()) } == 0 {
        Err(std::io::Error::last_os_error())
    } else {
        Ok(())
    }
}

impl ProjectsHandler {
    fn folder_work(&self) -> Work {
        Work {
            folders: self.project_folders.clone(),
            store: Arc::downgrade(&self.store),
        }
    }

    pub(super) fn start_project_folder_recovery(&self) {
        start_recovery(self.folder_work(), &self.health);
    }

    pub(super) async fn serve_project_folder(
        &self,
        method: &str,
        params: Value,
        route: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let admission = self.admission_for(route);
        admit(&admission)?;
        self.admit_store_method(method)?;
        let work = self.folder_work();
        if !self.health.origin.is_foreign() {
            work.recover().await?;
        }
        match method {
            ADD => {
                self.add_project_folder(work, params, route, admission, received)
                    .await
            }
            JOB | CANCEL => {
                let request: JobRequest = serde_json::from_value(params).map_err(invalid_params)?;
                let id = request.job_id;
                let lookup = id.clone();
                let status = work
                    .sql(received + SQL_BUDGET, move |store| {
                        store.project_folder_job(&lookup)?.ok_or_else(job_not_found)
                    })
                    .await?;
                if method == JOB || status.state.finished() {
                    return encode_result(status);
                }
                let control = self
                    .project_folders
                    .active
                    .lock()
                    .unwrap()
                    .get(&id)
                    .cloned()
                    .ok_or_else(|| {
                        HandlerError::new(
                            "folder_job_not_cancellable",
                            if status.state == State::Registering {
                                "the checkout is being registered"
                            } else {
                                "the job is no longer running"
                            },
                        )
                    })?;
                if control.phase.load(Ordering::Acquire) == REGISTERING {
                    return Err(HandlerError::new(
                        "folder_job_not_cancellable",
                        "the checkout is being registered",
                    ));
                }
                let summary = format!(
                    "Cancel project folder job {}{}",
                    entorhinal_core::prompt_text::escape_untrusted(&id),
                    self.paired_prompt_suffix(admission.paired_app_device())
                );
                let _guard = self
                    .confirm_project_folder(&summary, method, route, &admission, received)
                    .await?;
                if !control.cancel() {
                    return Err(HandlerError::new(
                        "folder_job_not_cancellable",
                        "the checkout is being registered",
                    ));
                }
                timeout_at(Instant::now() + SQL_BUDGET, control.settled.cancelled())
                    .await
                    .map_err(|_| sql_timeout())?;
                let status = work
                    .sql(Instant::now() + SQL_BUDGET, move |store| {
                        store.project_folder_job(&id)?.ok_or_else(job_not_found)
                    })
                    .await?;
                encode_result(status)
            }
            _ => Err(HandlerError::new(
                "unknown_method",
                "not a project folder operation",
            )),
        }
    }

    async fn confirm_project_folder(
        &self,
        summary: &str,
        method: &str,
        route: RouteKey,
        admission: &RouteAdmission,
        received: Instant,
    ) -> Result<ConfirmationGuard, HandlerError> {
        let mut guard = ConfirmationGuard::take(&self.confirmation_slot, route)?;
        if !self.route_admissions().contains_key(&route) {
            return Err(OperatorConfirmError::Declined.into());
        }
        let confirm = if admission.paired_app_device().is_some() {
            self.operator_confirmer.confirm_operator(summary, route)
        } else {
            self.operator_confirmer
                .confirm_operation(summary, route, method)
        };
        let deadline = received + crate::shared_write::OPERATOR_BOUND;
        tokio::select! {
            biased;
            _ = guard.cancelled.wait_for(|closed| *closed) => return Err(OperatorConfirmError::Declined.into()),
            result = timeout_at(deadline, confirm) => {
                result.map_err(|_| OperatorConfirmError::Declined)??;
            }
        }
        if Instant::now() >= deadline || *guard.cancelled.borrow_and_update() {
            return Err(OperatorConfirmError::Declined.into());
        }
        Ok(guard)
    }

    async fn add_project_folder(
        &self,
        work: Work,
        params: Value,
        route: RouteKey,
        admission: RouteAdmission,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let request: Request = serde_json::from_value(params).map_err(invalid_params)?;
        let key = request.validate()?;
        let digest = crate::hub_write::params_digest(
            ADD,
            &serde_json::to_value(&request).map_err(invalid_params)?,
        )?;
        let deadline = received + SQL_BUDGET;
        let _submission = timeout_at(deadline, self.project_folders.submissions.acquire())
            .await
            .map_err(|_| sql_timeout())?
            .expect("folder admission semaphore is never closed");
        let req_key = request.request_key.clone();
        let proof = digest.clone();
        if let Some(id) = work
            .sql(deadline, move |store| {
                Ok(store.project_folder_replay(&req_key, &proof)?)
            })
            .await?
        {
            return encode_result(json!({"job_id":id}));
        }
        let principal = principal_label(admission.principal.as_ref());
        let plan = work
            .sql(deadline, move |store| {
                let destination = store.project_folder_destination(
                    request.workspace_id.as_deref(),
                    request.project_id(),
                    &key,
                )?;
                let plan = Plan {
                    request,
                    key,
                    destination,
                    principal,
                };
                existing(&plan.target())?;
                Ok(plan)
            })
            .await?;
        let git = self.project_folders.git.preflight().await?;
        let summary = folder_creation_summary(
            &plan.target().to_string_lossy(),
            &plan.request.source,
            &self.paired_prompt_suffix(admission.paired_app_device()),
        )
        .ok_or_else(|| {
            HandlerError::new(
                "operator_summary_too_long",
                "the folder and source do not fit in one presence prompt",
            )
        })?;
        let guard = self
            .confirm_project_folder(&summary, ADD, route, &admission, received)
            .await?;
        let handler = self.this.get().cloned().ok_or_else(|| {
            HandlerError::new(
                "storage_unavailable",
                "project folder jobs need the served handler",
            )
        })?;
        let id = crate::hub_write::new_op_id()?;
        #[cfg(test)]
        let id = self
            .project_folders
            .git
            .fixture
            .as_ref()
            .map_or(id.clone(), |fixture| fixture.job_id(id));
        // Once the job row commits, a lost response must not strand it. The
        // detached task owns submission through both insert and worker launch.
        let (ready, reply) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let deadline = Instant::now() + SQL_BUDGET;
            let plan = Arc::new(plan);
            let checked = plan.clone();
            let job = id.clone();
            let result = work
                .sql(deadline, move |store| {
                    if *guard.cancelled.borrow() {
                        return Err(OperatorConfirmError::Declined.into());
                    }
                    checked.recheck(store)?;
                    existing(&checked.target())?;
                    Ok(store.insert_project_folder_job(NewJob {
                        id: &job,
                        request_key: &checked.request.request_key,
                        digest: &digest,
                        destination: &checked.destination,
                        name: &checked.request.name,
                        project: checked.request.project_id(),
                        source_key: &checked.key,
                        deadline: deadline.into_std(),
                    })?)
                })
                .await;
            let run = matches!(&result, Ok(saved) if saved == &id);
            let control = Arc::new(Control::default());
            if run {
                let mut active = work.folders.active.lock().unwrap();
                active.insert(id.clone(), control.clone());
                if work.folders.stop.is_cancelled() {
                    control.cancel();
                }
                work.folders.changed();
            }
            let _ = ready.send(result);
            if run {
                work.run(handler, plan, id, control, git).await;
            }
        });
        let id = reply.await.map_err(|_| {
            HandlerError::new("storage_error", "project folder admission task stopped")
        })??;
        encode_result(json!({"job_id": id}))
    }
}

pub(super) fn recover_after_install(
    folders: Arc<Folders>,
    store: &Arc<StoreSlot>,
    health: &crate::HealthGauges,
) {
    start_recovery(
        Work {
            folders,
            store: Arc::downgrade(store),
        },
        health,
    );
}

fn start_recovery(work: Work, health: &crate::HealthGauges) {
    if health.origin.is_foreign() || !health.store_ready.load(Ordering::Acquire) {
        return;
    }
    let folders = work.folders.clone();
    let mut recovery = folders.recovery_task.lock().unwrap();
    if folders.stop.is_cancelled() || recovery.as_ref().is_some_and(|task| !task.is_finished()) {
        return;
    }
    *recovery = Some(tokio::spawn(async move {
        if let Err(error) = work.recover().await {
            tracing::warn!(target: "store", code = %error.code, "could not recover interrupted project folder jobs");
        }
    }));
}

struct CheckoutPaths {
    stage: PathBuf,
    final_path: PathBuf,
    file: Option<String>,
    published: bool,
    keep: bool,
}

impl Work {
    async fn run(
        self,
        handler: Weak<ProjectsHandler>,
        plan: Arc<Plan>,
        id: String,
        control: Arc<Control>,
        git: git::LocatedGit,
    ) {
        let parent = Path::new(&plan.destination.root);
        let mut paths = CheckoutPaths {
            stage: staging(parent, &id),
            final_path: plan.target(),
            file: None,
            published: false,
            keep: false,
        };
        let mut status = Status::preparing(id.clone());
        let result = self
            .create_checkout(&plan, &control, &mut paths, &mut status, git)
            .await;
        let result = match result {
            Ok(registration) => {
                self.register_checkout(
                    &handler,
                    &plan,
                    &control,
                    &mut paths,
                    &mut status,
                    registration,
                )
                .await
            }
            Err(error) => Err(error),
        };
        match result {
            Ok(Some(project_id)) => {
                if let Err(error) = self.done(status, project_id, &paths.final_path).await {
                    tracing::warn!(target: "store", code = %error.code, "could not finish project folder checkpoint");
                }
            }
            Ok(None) => {} // A write is still open, or shutdown left the job for recovery.
            Err(error) => self.fail(status, paths, error).await,
        }
        self.finish(&id, &control);
    }

    async fn fail(&self, mut status: Status, paths: CheckoutPaths, error: HandlerError) {
        let keep_checkout = paths.keep || target_removed(&error);
        status.waiting_for = None;
        status.state = if error.code == "cancelled" {
            State::Cancelled
        } else {
            State::Failed
        };
        if status.state == State::Failed {
            status.retry_after_ms = error
                .detail
                .as_ref()
                .and_then(|detail| detail.get("retry_after_ms"))
                .and_then(Value::as_u64);
            status.reason = Some(error.code);
            status.message = Some(error.message);
        }
        if keep_checkout {
            let path = if paths.published {
                &paths.final_path
            } else {
                &paths.stage
            };
            let location = path.to_string_lossy().into_owned();
            if paths.keep {
                let message = status
                    .message
                    .take()
                    .unwrap_or_else(|| "Folder creation was cancelled".into());
                status.message = Some(format!(
                    "{}. The folder was left at {location}.",
                    message.trim_end_matches('.')
                ));
            }
            status.path = Some(location);
        } else {
            let left = if paths.published {
                paths.final_path.to_string_lossy().into_owned()
            } else {
                paths.stage.to_string_lossy().into_owned()
            };
            if let Err(cleanup) = self.cleanup(paths).await {
                // Nothing owns this job once it returns, so an unfinished one
                // would keep its state and block removing its project until a
                // restart. Settle it and say where the folder is.
                tracing::warn!(target: "store", code = %cleanup.code, "could not clean up project folder job");
                let note = format!("The folder could not be deleted and was left at {left}.");
                status.message = Some(match status.message.take() {
                    Some(message) => format!("{}. {note}", message.trim_end_matches('.')),
                    None => note,
                });
                status.path = Some(left);
            }
        }
        if let Err(error) = self.checkpoint(&status, None).await {
            tracing::warn!(target: "store", code = %error.code, "could not finish project folder checkpoint");
        }
    }

    fn finish(&self, id: &str, control: &Control) {
        self.folders.active.lock().unwrap().remove(id);
        control.settled.cancel();
    }

    async fn cleanup(&self, paths: CheckoutPaths) -> Result<(), HandlerError> {
        let Some(file) = paths.file else {
            return Ok(());
        };
        let path = if paths.published {
            let lookup = paths.final_path.to_string_lossy().into_owned();
            if self
                .sql(Instant::now() + SQL_BUDGET, move |store| {
                    Ok(store.project_folder_registered_path(&lookup)?.is_some())
                })
                .await?
            {
                return Ok(());
            }
            paths.final_path
        } else {
            paths.stage
        };
        self.remove_checkout(&path, &file).await
    }

    /// Delete an unfinished checkout, retrying for a moment.
    async fn remove_checkout(&self, path: &Path, file: &str) -> Result<(), HandlerError> {
        let mut retries = CLEANUP_RETRIES.into_iter();
        loop {
            let (path, file) = (path.to_owned(), file.to_owned());
            #[cfg(test)]
            let refused = self
                .folders
                .cleanup_failures
                .try_update(Ordering::AcqRel, Ordering::Acquire, |left| {
                    left.checked_sub(1)
                })
                .is_ok();
            let removed = disk(move || {
                #[cfg(test)]
                if refused {
                    return Err(HandlerError::new("clone_failed", "injected failure"));
                }
                remove_owned(&path, &file)
            })
            .await;
            match (removed, retries.next()) {
                (Err(_), Some(delay)) => tokio::time::sleep(delay).await,
                (removed, _) => return removed,
            }
        }
    }

    async fn create_checkout(
        &self,
        plan: &Arc<Plan>,
        control: &Control,
        paths: &mut CheckoutPaths,
        status: &mut Status,
        git: git::LocatedGit,
    ) -> Result<Registration, HandlerError> {
        let cancel = &control.cancel;
        let is_clone = !matches!(plan.request.source, Source::Empty);
        let token = if let Source::Github {
            installation_id,
            repository,
        } = &plan.request.source
        {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(cancelled()),
                token = self.folders.tokens.mint(*installation_id, repository) => Some(token?),
            }
        } else {
            None
        };
        if cancel.is_cancelled() {
            return Err(cancelled());
        }
        let stage = paths.stage.clone();
        let checked = plan.clone();
        paths.file = Some(
            disk(move || {
                if file_id(Path::new(&checked.destination.root)).as_deref()
                    != Some(&checked.destination.file_id)
                {
                    return Err(stale());
                }
                existing(&checked.target())?;
                std::fs::create_dir(&stage).map_err(git::io_error)?;
                file_id(&stage).ok_or_else(|| {
                    let _ = std::fs::remove_dir(&stage);
                    HandlerError::new("clone_failed", "cannot identify the staging folder")
                })
            })
            .await?,
        );
        if is_clone {
            status.state = State::Cloning;
        }
        self.checkpoint(status, paths.file.clone()).await?;
        let (progress_tx, mut progress) = watch::channel(git::Progress::default());
        let prepare = git.prepare(
            &plan.request.source,
            &paths.stage,
            token,
            &progress_tx,
            cancel,
        );
        tokio::pin!(prepare);
        let mut next = tokio::time::interval(Duration::from_millis(400));
        next.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                result = &mut prepare => { result?; break; },
                _ = next.tick(), if is_clone => {
                    if progress.has_changed().unwrap_or(false) {
                        copy_progress(status, *progress.borrow_and_update());
                        if let Err(error) = self.checkpoint(status, None).await {
                            tracing::warn!(target: "store", code = %error.code, "could not save clone progress");
                        }
                    }
                }
            }
        }
        copy_progress(status, *progress.borrow());
        let contents = if is_clone {
            status.state = State::CheckingOut;
            self.checkpoint(status, None).await?;
            git.checkout(&paths.stage, cancel).await?
        } else {
            git::Contents::default()
        };
        status.has_submodules = Some(contents.has_submodules);
        status.has_lfs = Some(contents.has_lfs);
        if !control.register() {
            return Err(cancelled());
        }
        let checkout = paths.file.clone().expect("created checkout has a file id");
        let stage = paths.stage.clone();
        let checked = plan.clone();
        let file = checkout.clone();
        disk(move || check_checkout(&checked.destination, &stage, &file)).await?;
        // Recovery can preserve this checkout even if the process stops
        // before the rename. Earlier checkpoints may contain partial clones.
        status.state = State::Registering;
        self.checkpoint(status, None).await?;
        let checked = plan.clone();
        let removed = match self
            .sql(Instant::now() + SQL_BUDGET, move |store| {
                checked.recheck(store)
            })
            .await
        {
            Ok(()) => None,
            Err(error) if target_removed(&error) => Some(error),
            Err(error) => return Err(error),
        };
        let from = paths.stage.clone();
        let to = paths.final_path.clone();
        let checked = plan.clone();
        let file = checkout.clone();
        disk(move || {
            check_checkout(&checked.destination, &from, &file)?;
            rename_exclusive(&from, &to).map_err(|error| {
                if to.symlink_metadata().is_ok() {
                    folder_exists()
                } else {
                    git::io_error(error)
                }
            })
        })
        .await?;
        paths.published = true;
        if let Some(error) = removed {
            return Err(error);
        }
        Ok(Registration {
            destination: plan.destination.clone(),
            project_id: plan.request.project_id().map(str::to_owned),
            root_key: plan.key.clone(),
            path: paths.final_path.to_string_lossy().into_owned(),
            file_id: checkout,
            label: plan.request.name.clone(),
        })
    }

    async fn register_checkout(
        &self,
        handler: &Weak<ProjectsHandler>,
        plan: &Plan,
        control: &Control,
        paths: &mut CheckoutPaths,
        status: &mut Status,
        registration: Registration,
    ) -> Result<Option<String>, HandlerError> {
        let is_clone = !matches!(plan.request.source, Source::Empty);
        let mut deadline = None;
        let mut last_transient = None;
        let mut delays = REGISTRATION_DELAYS.into_iter().chain(std::iter::repeat(60));
        let mut open = false;
        loop {
            let result = self
                .registration_attempt(handler, plan, status, &registration, deadline)
                .await;
            let error = match result {
                Ok(project) => return Ok(Some(project)),
                Err(error) => error,
            };
            // A reply deadline does not cancel a blocking registration.
            // Look up this request's outcome before retrying or cleaning up.
            self.folders.sql.wait().await;
            match self
                .registration_outcome(
                    &status.job_id,
                    &paths.final_path,
                    registration.project_id.is_some(),
                )
                .await
            {
                Ok(RegistrationOutcome::Done(project)) => return Ok(Some(project)),
                Ok(RegistrationOutcome::Refused(error)) => {
                    paths.keep |= open;
                    return Err(error);
                }
                Ok(RegistrationOutcome::Pending) => open = true,
                Ok(RegistrationOutcome::Missing) => open = false,
                Err(_) => {
                    self.hand_off_registration(status).await;
                    return Ok(None);
                }
            }
            let transient = transient_registration(&error);
            if transient {
                last_transient = Some(error.code.clone());
            }
            if !open
                && error.code == "catalog_timeout"
                && deadline.is_some_and(|end| Instant::now() >= end)
            {
                // The retry window can shorten an attempt's usual deadline.
                // Keep the checkout when that deadline, not a refusal, ends the wait.
                paths.keep = true;
                return Err(registration_timed_out(
                    last_transient.as_deref().unwrap_or("hub_unavailable"),
                ));
            }
            if !is_clone || !transient {
                if open {
                    self.hand_off_registration(status).await;
                    return Ok(None);
                }
                return Err(error);
            }

            let now = Instant::now();
            let end = *deadline.get_or_insert(now + REGISTRATION_BUDGET);
            let next = now + Duration::from_secs(delays.next().expect("unbounded retry delays"));
            if !open {
                control.allow_cancel_between_attempts();
            }
            status.waiting_for = Some(WaitingFor::MainComputer);
            if let Err(error) = self.checkpoint(status, None).await {
                if open {
                    // Even a failed status write must not permit deletion or
                    // cancellation of a checkout whose registration can land.
                    self.hand_off_registration(status).await;
                    return Ok(None);
                }
                tracing::warn!(target: "store", code = %error.code, "could not record project folder wait");
            }
            tokio::select! {
                biased;
                _ = self.folders.stop.cancelled() => return Ok(None),
                _ = control.cancel.cancelled(), if !open => {
                    paths.keep = true;
                    return Err(cancelled());
                }
                _ = tokio::time::sleep_until(next.min(end)) => {}
            }
            if Instant::now() >= end {
                if open {
                    self.hand_off_registration(status).await;
                    return Ok(None);
                }
                paths.keep = true;
                return Err(registration_timed_out(&error.code));
            }
            if !open && !control.register() {
                paths.keep = true;
                return Err(cancelled());
            }
        }
    }

    async fn registration_attempt(
        &self,
        handler: &Weak<ProjectsHandler>,
        plan: &Plan,
        status: &Status,
        registration: &Registration,
        deadline: Option<Instant>,
    ) -> Result<String, HandlerError> {
        // Pause after publishing the checkout so tests can read and cancel during registration.
        #[cfg(test)]
        if let Some(gate) = self.folders.registration_gate.get() {
            if let Some(error) = gate.wait().await {
                return Err(error);
            }
        }
        let result = handler
            .upgrade()
            .ok_or_else(crate::hub_write::store_unavailable)?
            .register_project_folder(
                registration.clone(),
                &status.job_id,
                &plan.principal,
                &self.folders.sql,
                deadline,
            )
            .await;
        #[cfg(test)]
        if result.is_ok()
            && self
                .folders
                .registration_gate
                .get()
                .is_some_and(tests::RegistrationGate::lose_reply)
        {
            return Err(HandlerError::new(
                "hub_write_unsettled",
                "no confirmed hub reply",
            ));
        }
        result
    }
}

fn check_checkout(
    destination: &Destination,
    path: &Path,
    checkout: &str,
) -> Result<(), HandlerError> {
    if file_id(Path::new(&destination.root)).as_deref() != Some(&destination.file_id)
        || file_id(path).as_deref() != Some(checkout)
    {
        return Err(stale());
    }
    Ok(())
}

fn transient_registration(error: &HandlerError) -> bool {
    matches!(
        error.code.as_str(),
        "hub_not_ready" | "hub_unavailable" | "identity_log_contended" | "hub_write_unsettled"
    )
}

fn registration_timed_out(code: &str) -> HandlerError {
    HandlerError::new(code, "The main computer could not register the folder")
}

fn copy_progress(status: &mut Status, progress: git::Progress) {
    status.received_bytes = progress.received_bytes;
    status.objects = progress.objects;
    status.total_objects = progress.total_objects;
}

fn cancelled() -> HandlerError {
    HandlerError::new("cancelled", "folder creation was cancelled")
}
