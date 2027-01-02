//! Root bindings: which physical checkout a registered root is, since when, and
//! whether the operator has approved it.
//!
//! A registered root is a path, and a path outlives the checkout at it: delete a
//! repository, clone a different one to the same folder, and every record keyed
//! by the path now describes the new checkout. Three facts close that gap:
//!
//! - **Incarnation.** At binding, a random token is written to
//!   `<git common dir>/cortexkit-root-incarnation`. It is local git metadata,
//!   never tracked content, so a fresh clone has none and gets a new one. A
//!   worktree reaches the same common directory, so it shares its repository's
//!   token.
//! - **Registration epoch.** A random value minted for each binding lifetime.
//!   Removing a root retires its epoch; adding the same unchanged checkout back
//!   keeps the token but gets a new epoch, so anything captured under the old
//!   one stays unapproved.
//! - **Approval.** Keyed by epoch, so it can never carry over to a new lifetime
//!   or a replaced checkout.
//!
//! Every change is a journal entry carrying the values it wrote, so a rebuild
//! reproduces the bindings without reading the disk.

use std::{
    any::Any,
    collections::BTreeMap,
    fs,
    io::{ErrorKind, Write},
    path::{Path, PathBuf},
    sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError},
    time::{Duration, Instant},
};

#[cfg(test)]
use std::sync::atomic::{AtomicU64, Ordering};

use cortexkit_paths::ProjectRootId;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::{
    canonical_query_path, implicit_project_id,
    mutations::{domain, root_conflict, Action},
    path_prefix_or_equal,
    workspace_approval::FolderIdentity,
    RegistryError, RegistryStore, ResolveReply,
};

/// Migration 3. `derived_root_parent` gains the binding a worker container was
/// attached under, so a worktree inside it can be checked against that binding.
pub const V3_ROOT_BINDINGS: &str = r#"
CREATE TABLE root_binding (
    canonical_root TEXT PRIMARY KEY,
    project_id TEXT NOT NULL,
    incarnation TEXT NOT NULL,
    registration_epoch TEXT NOT NULL UNIQUE,
    bound_seq INTEGER NOT NULL
);
CREATE TABLE retired_binding (
    registration_epoch TEXT PRIMARY KEY,
    canonical_root TEXT NOT NULL,
    project_id TEXT NOT NULL,
    incarnation TEXT NOT NULL,
    reason TEXT NOT NULL CHECK (reason IN ('removed', 'replaced')),
    retired_seq INTEGER NOT NULL
);
CREATE TABLE root_approval (
    registration_epoch TEXT PRIMARY KEY,
    approved_seq INTEGER NOT NULL
);
ALTER TABLE derived_root_parent ADD COLUMN source_root TEXT NULL;
ALTER TABLE derived_root_parent ADD COLUMN registration_epoch TEXT NULL;
"#;

pub(crate) const V61_PROJECT_FOLDER_IDENTITY: &str = "
ALTER TABLE root_binding ADD COLUMN file_id TEXT NULL;
ALTER TABLE root_binding ADD COLUMN volume_uuid TEXT NULL;
";

pub(crate) const UPDATE_IDENTITY: &str = "update_project_root_binding_identity";
pub(crate) const UPGRADE_PLAIN_TO_GIT: &str = "upgrade_plain_root_to_git";

/// The token file's name inside the git common directory.
pub const INCARNATION_FILE: &str = "cortexkit-root-incarnation";

/// Where binding tokens and epochs come from. Random in production; a counter in
/// tests, so golden replies are byte-stable.
#[derive(Debug)]
pub(crate) enum IdSource {
    Random,
    #[cfg(test)]
    Sequence(AtomicU64),
}

impl IdSource {
    pub(crate) fn hex(&self, bytes: usize) -> Result<String, RegistryError> {
        let mut buffer = vec![0u8; bytes];
        match self {
            Self::Random => getrandom::getrandom(&mut buffer)
                .map_err(|error| domain("entropy_unavailable", error.to_string()))?,
            #[cfg(test)]
            Self::Sequence(next) => {
                let value = next.fetch_add(1, Ordering::Relaxed) + 1;
                buffer[bytes - 8..].copy_from_slice(&value.to_be_bytes());
            }
        }
        Ok(buffer.iter().map(|byte| format!("{byte:02x}")).collect())
    }
}

/// One root of a project, as a caller needs it to decide whether work may run
/// there.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RootRecord {
    pub root: String,
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        rename = "replacedRoots"
    )]
    pub replaced_roots: Vec<String>,
    pub remotes: Vec<GitRemote>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remotes_error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub root_key: Option<crate::RootKey>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub root_key_mismatch: Option<bool>,
    /// Null unless `identity` is `bound`.
    pub incarnation: Option<Incarnation>,
    /// Null unless `identity` is `bound`.
    pub registration_epoch: Option<String>,
    /// Opaque registration guard, including for missing or unbound folders.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub registration_revision: Option<String>,
    /// `bound`: the checkout on disk is the one bound.
    /// `unbound`: registered, never bound (no binding yet).
    /// `unverifiable`: the folder or checkout identity cannot be read.
    /// `replaced`: the identity on disk is not the bound one.
    /// `retired`: a worktree whose container was attached under a binding that
    /// has since been retired.
    pub identity: &'static str,
    /// True only when the folder read ran out of time.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub timed_out: bool,
    pub approval: Approval,
    /// The folder's file-system identity, read from disk at request time; see
    /// [`crate::file_id`]. Only `enumerate` fills it, and it is omitted when the
    /// folder cannot be read.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file_id: Option<String>,
    /// Local maintenance hint; not part of the project read protocol.
    #[serde(skip)]
    pub needs_git_upgrade: bool,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct Incarnation {
    pub kind: &'static str,
    pub value: String,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Approval {
    /// `approved` only when the folder still matches the identity approved.
    pub state: &'static str,
    /// The journal entry that approved it; null when unapproved.
    pub journal_seq: Option<i64>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct GitRemote {
    pub name: String,
    pub owner: String,
    pub repo: String,
    pub owned: bool,
}

/// Fields carried by resolve replies except for worktree fallback. All are
/// serialized, as null where they do not apply.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RootFields {
    /// The registered root (root or walk) or the worktree top level
    /// (containment) the query falls in. Never a query subfolder.
    pub matched_root: Option<String>,
    /// For containment, the registered root the worktree was made from.
    /// Provenance only, not an extra root.
    pub source_root: Option<String>,
    /// The whole project for root and walk; the single worktree for
    /// containment; empty when the query authorizes nothing.
    pub root_records: Vec<RootRecord>,
    /// Answers a request carrying `executionBinding`, null otherwise.
    /// `active`: that binding is the root's current one and the checkout on
    /// disk is still it. `retired`: that binding ended when the root was
    /// removed. `replaced`: the checkout at the path is a different one.
    /// `unknown`: no record of that binding, or the disk cannot be read.
    pub binding_status: Option<&'static str>,
}

/// What an execution recorded about the root it was admitted under.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionBinding {
    pub root: String,
    pub incarnation: String,
    pub registration_epoch: String,
}

/// Result of reading a checkout's identity from disk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DiskIdentity {
    Token(String, Option<FolderIdentity>),
    NoToken(Option<FolderIdentity>),
    Folder(FolderIdentity),
    Unverifiable(IdentityFailure),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum IdentityReason {
    FolderMissing,
    FolderUnreadable,
    FolderPathChanged,
    NotRepositoryRoot,
    NotAGitRepository,
    GitIdentityUnavailable,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct IdentityFailure {
    pub(crate) reason: IdentityReason,
    pub(crate) message: String,
    pub(crate) timed_out: bool,
}

impl IdentityFailure {
    pub(crate) fn new(reason: IdentityReason, message: impl Into<String>) -> Self {
        Self {
            reason,
            message: message.into(),
            timed_out: false,
        }
    }

    fn git(message: impl Into<String>) -> Self {
        Self::new(
            IdentityReason::GitIdentityUnavailable,
            format!(
                "the Git checkout's identity cannot be read: {}",
                message.into()
            ),
        )
    }

    pub(crate) fn git_became_plain() -> Self {
        Self::new(
            IdentityReason::NotAGitRepository,
            "this folder is no longer a Git checkout; restore its Git metadata or rebind the folder before approving it",
        )
    }

    pub(crate) fn detail(&self, root: &str) -> serde_json::Value {
        let mut detail = json!({"reason": self.reason, "root": root});
        if self.timed_out {
            detail["timed_out"] = json!(true);
        }
        detail
    }

    pub(crate) fn refusal(self, root: &str) -> RegistryError {
        RegistryError::Domain {
            code: "root_identity_unverifiable".into(),
            message: format!("{root}: {}", self.message),
            detail: Some(self.detail(root)),
        }
    }

    pub(crate) fn approval_refusal(self, root: &str) -> RegistryError {
        RegistryError::Domain {
            code: "root_not_bound".into(),
            message: format!("{root}: {}; nothing is approved", self.message),
            detail: Some(self.detail(root)),
        }
    }
}

#[derive(Clone)]
pub(crate) enum RootLocation {
    Git(PathBuf),
    Folder(FolderIdentity),
}

/// How long one root's folder checks may take before the caller moves on.
const ROOT_READ_LIMIT: Duration = Duration::from_secs(2);

// Keep abandoned entries until their worker exits, so another caller never
// starts a second filesystem worker for the same path.
static ROOT_READS: Mutex<BTreeMap<String, Arc<RootRead>>> = Mutex::new(BTreeMap::new());

/// Each operation has one result type and performs the same read at a given path.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum RootReadKind {
    Location,
    DiskIdentity,
    Checkout,
    ApprovalCheckout,
    FolderIdentity,
    FileId,
    BindingIdentity,
    GithubRemotes,
    FolderPresence,
}

type RootReadValue = Box<dyn Any + Send>;

enum RootReadPhase {
    Running,
    Abandoned,
    Finished {
        at: Instant,
        value: Option<RootReadValue>,
    },
}

fn active_root_reads() -> MutexGuard<'static, BTreeMap<String, Arc<RootRead>>> {
    ROOT_READS.lock().unwrap_or_else(PoisonError::into_inner)
}

struct RootRead {
    kind: Option<RootReadKind>,
    deadline: Instant,
    phase: Mutex<RootReadPhase>,
    changed: Condvar,
}

impl RootRead {
    fn phase(&self) -> MutexGuard<'_, RootReadPhase> {
        self.phase.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn wait(&self, deadline: Instant) -> Result<MutexGuard<'_, RootReadPhase>, IdentityFailure> {
        let mut phase = self.phase();
        loop {
            match *phase {
                RootReadPhase::Finished { at, .. } if at < deadline => return Ok(phase),
                RootReadPhase::Finished { .. } | RootReadPhase::Abandoned => {
                    return Err(root_read_timed_out());
                }
                RootReadPhase::Running => {}
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                // A caller may have less time left than this worker if it
                // previously waited for another operation on the same path.
                if deadline == self.deadline {
                    *phase = RootReadPhase::Abandoned;
                    self.changed.notify_all();
                }
                return Err(root_read_timed_out());
            }
            phase = self
                .changed
                .wait_timeout(phase, remaining)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }
}

struct RootReadWorker {
    root: String,
    read: Arc<RootRead>,
    value: Option<RootReadValue>,
}

impl Drop for RootReadWorker {
    fn drop(&mut self) {
        // Clear the path and publish completion together, including on unwind.
        // When taking both locks, take the map before the phase.
        let mut active = active_root_reads();
        let mut phase = self.read.phase();
        let at = Instant::now();
        if matches!(*phase, RootReadPhase::Running) {
            *phase = RootReadPhase::Finished {
                at,
                value: if at < self.read.deadline {
                    self.value.take()
                } else {
                    None
                },
            };
        }
        active.remove(&self.root);
        self.read.changed.notify_all();
    }
}

#[cfg(any(test, feature = "test-fixtures"))]
type RootReadHooks = std::collections::BTreeMap<String, Box<dyn FnOnce() + Send>>;
#[cfg(any(test, feature = "test-fixtures"))]
static ROOT_READ_HOOKS: std::sync::Mutex<RootReadHooks> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

#[cfg(any(test, feature = "test-fixtures"))]
impl RegistryStore {
    /// Run a test hook on the next filesystem worker for this exact path.
    pub fn before_root_read(root: String, hook: impl FnOnce() + Send + 'static) {
        assert!(ROOT_READ_HOOKS
            .lock()
            .unwrap()
            .insert(root, Box::new(hook))
            .is_none());
    }
}

/// Bound an operation that needs its own result, without running it alongside
/// another filesystem probe of this path. Probes must not call `read_root`.
pub(crate) fn read_root<T: Send + 'static>(
    root: &str,
    read: impl FnOnce(&str) -> T + Send + 'static,
) -> Result<T, IdentityFailure> {
    read_root_until(root, None, read)
}

fn read_root_until<T: Send + 'static>(
    root: &str,
    deadline: Option<Instant>,
    read: impl FnOnce(&str) -> T + Send + 'static,
) -> Result<T, IdentityFailure> {
    run_root_read(root, None, deadline, read, |value| {
        value.take().map(|value| {
            *value
                .downcast::<T>()
                .expect("an unshared root read has one caller")
        })
    })
}

/// Share a filesystem result with callers of the same operation on this path.
pub(crate) fn read_shared_root<T: Clone + Send + 'static>(
    root: &str,
    kind: RootReadKind,
    read: impl FnOnce(&str) -> T + Send + 'static,
) -> Result<T, IdentityFailure> {
    run_root_read(root, Some(kind), None, read, |value| {
        value.as_ref().map(|value| {
            value
                .downcast_ref::<T>()
                .expect("a root read kind has one result type")
                .clone()
        })
    })
}

fn root_read_unavailable() -> IdentityFailure {
    IdentityFailure::new(
        IdentityReason::FolderUnreadable,
        "the project folder cannot be read yet; the computer may be asking for permission",
    )
}

fn root_read_timed_out() -> IdentityFailure {
    IdentityFailure {
        timed_out: true,
        ..root_read_unavailable()
    }
}

fn root_read_limit(_root: &str) -> Duration {
    // Test builds keep the real deadline only for a probe a test deliberately
    // stalls. An ordinary read on a loaded test runner (Windows CI spawning git)
    // can take longer than 2 s, and must not turn into `folder_unreadable`.
    #[cfg(any(test, feature = "test-fixtures"))]
    if !ROOT_READ_HOOKS.lock().unwrap().contains_key(_root) {
        return Duration::from_secs(120);
    }
    ROOT_READ_LIMIT
}

fn run_root_read<T: Send + 'static>(
    root: &str,
    kind: Option<RootReadKind>,
    mut deadline: Option<Instant>,
    read: impl FnOnce(&str) -> T + Send + 'static,
    result: impl FnOnce(&mut Option<RootReadValue>) -> Option<T>,
) -> Result<T, IdentityFailure> {
    // macOS may block a filesystem call indefinitely while asking permission.
    // All callers on a path use the active worker's deadline. A different
    // operation can start after it finishes, but only with the time left.
    let (reading, deadline) = loop {
        let mut active = active_root_reads();
        let now = Instant::now();
        if deadline.is_some_and(|deadline| deadline <= now) {
            return Err(root_read_timed_out());
        }
        if let Some(reading) = active.get(root).cloned() {
            drop(active);
            let until = deadline.map_or(reading.deadline, |until| until.min(reading.deadline));
            #[cfg(test)]
            root_read_limit_tests::notify_join(root, until);
            if kind.is_some() && kind == reading.kind {
                break (reading, until);
            }
            drop(reading.wait(until)?);
            deadline = Some(until);
            continue;
        }

        let limit = now + root_read_limit(root);
        let deadline = deadline.map_or(limit, |deadline| deadline.min(limit));
        let reading = Arc::new(RootRead {
            kind,
            deadline,
            phase: Mutex::new(RootReadPhase::Running),
            changed: Condvar::new(),
        });
        active.insert(root.to_owned(), Arc::clone(&reading));
        drop(active);

        let mut worker = RootReadWorker {
            root: root.to_owned(),
            read: Arc::clone(&reading),
            value: None,
        };
        std::thread::Builder::new()
            .name("root-read".into())
            .spawn(move || {
                #[cfg(any(test, feature = "test-fixtures"))]
                {
                    let hook = ROOT_READ_HOOKS.lock().unwrap().remove(&worker.root);
                    if let Some(hook) = hook {
                        hook();
                    }
                }
                worker.value = Some(Box::new(read(&worker.root)));
                drop(worker);
            })
            .map_err(|_| root_read_unavailable())?;
        break (reading, deadline);
    };
    let mut phase = reading.wait(deadline)?;
    match &mut *phase {
        RootReadPhase::Finished { value, .. } => result(value).ok_or_else(root_read_unavailable),
        _ => unreachable!("waiting succeeded only if the read finished"),
    }
}

#[derive(Clone, Copy)]
pub enum FolderPresence {
    Present,
    Missing,
    Unreadable,
}

/// Probe a folder without inspecting or recording its binding identity.
pub fn probe_registered_folder(root: &str, deadline: Instant) -> FolderPresence {
    run_root_read(
        root,
        Some(RootReadKind::FolderPresence),
        Some(deadline),
        |root| match fs::read_dir(root) {
            Ok(_) => FolderPresence::Present,
            Err(error) if error.kind() == ErrorKind::NotFound => FolderPresence::Missing,
            Err(_) => FolderPresence::Unreadable,
        },
        |value| value.as_ref()?.downcast_ref::<FolderPresence>().copied(),
    )
    .unwrap_or(FolderPresence::Unreadable)
}

pub(crate) fn root_location(root: &str) -> Result<RootLocation, IdentityFailure> {
    read_shared_root(root, RootReadKind::Location, root_location_now)?
}

pub(crate) fn root_file_id(root: &str) -> Result<Option<String>, IdentityFailure> {
    read_shared_root(root, RootReadKind::FileId, |root| {
        super::file_id(Path::new(root))
    })
}

pub(crate) fn root_location_now(root: &str) -> Result<RootLocation, IdentityFailure> {
    let path = Path::new(root);
    let metadata = path.metadata().map_err(|error| {
        if error.kind() == ErrorKind::NotFound {
            IdentityFailure::new(
                IdentityReason::FolderMissing,
                "the project folder does not exist",
            )
        } else {
            IdentityFailure::new(
                IdentityReason::FolderUnreadable,
                "the project folder cannot be read",
            )
        }
    })?;
    if !metadata.is_dir() {
        return Err(IdentityFailure::new(
            IdentityReason::FolderUnreadable,
            "the project path is not a folder",
        ));
    }
    for ancestor in path.ancestors() {
        // Do not mistake broken git metadata or an unreadable ancestor for a
        // plain folder. Subfolders of a checkout do not get their own binding.
        match ancestor.join(".git").symlink_metadata() {
            Ok(_) if ancestor == path => {
                return git_common_dir(path)
                    .map(RootLocation::Git)
                    .map_err(IdentityFailure::git);
            }
            Ok(_) => {
                return Err(IdentityFailure::new(
                    IdentityReason::NotRepositoryRoot,
                    "link the Git checkout's top-level folder instead",
                ));
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(IdentityFailure::git(error.to_string())),
        }
        // Bare repositories have the administrative files in the root itself.
        if ancestor.join("HEAD").is_file()
            && ancestor.join("objects").is_dir()
            && ancestor.join("refs").is_dir()
        {
            return Err(IdentityFailure::new(
                IdentityReason::NotRepositoryRoot,
                "a bare Git repository has no checkout to link",
            ));
        }
    }
    match RegistryStore::canonical_mutation_root_now(root) {
        Ok(canonical) if canonical == root => {}
        Ok(_) => {
            return Err(IdentityFailure::new(
                IdentityReason::FolderPathChanged,
                "the project folder now resolves to a different path",
            ))
        }
        Err(_) => {
            return Err(IdentityFailure::new(
                IdentityReason::FolderUnreadable,
                "the project folder cannot be read",
            ))
        }
    }
    FolderIdentity::read_now(root)
        .map(RootLocation::Folder)
        .ok_or_else(|| {
            IdentityFailure::new(
                IdentityReason::FolderUnreadable,
                "the project folder's file identity cannot be read",
            )
        })
}

/// The git common directory for a checkout, read from the filesystem only.
///
/// A `.git` directory, including a symlink to one, names the admin directory.
/// A `.git` file names it through a `gitdir:` pointer. If that directory has a
/// `commondir`, follow it for worktrees; otherwise the admin directory itself
/// is the common directory, as for submodules and separate-git-dir checkouts.
/// Missing `.git` or admin directories cannot establish repository identity.
fn git_common_dir(root: &Path) -> Result<PathBuf, String> {
    let dot_git = root.join(".git");
    let metadata =
        fs::metadata(&dot_git).map_err(|error| format!("{}: {error}", dot_git.display()))?;
    let admin = if metadata.is_dir() {
        dot_git
    } else {
        let text = fs::read_to_string(&dot_git).map_err(|error| error.to_string())?;
        let target = text
            .trim()
            .strip_prefix("gitdir:")
            .map(str::trim)
            .ok_or_else(|| format!("{}: not a gitdir pointer", dot_git.display()))?;
        absolute_from(root, target)
    };
    if !admin.is_dir() {
        return Err(format!(
            "worktree admin directory {} is missing",
            admin.display()
        ));
    }
    let common = match fs::read_to_string(admin.join("commondir")) {
        Ok(common) => absolute_from(&admin, common.trim()),
        Err(error) if error.kind() == ErrorKind::NotFound => admin,
        Err(error) => return Err(format!("{}: {error}", admin.join("commondir").display())),
    };
    // Repository identity must use the same non-verbatim Windows spelling as
    // registered roots, rather than std::fs::canonicalize's extended prefix.
    ProjectRootId::from_path(common)
        .map(ProjectRootId::into_path_buf)
        .map_err(|error| error.to_string())
}

fn absolute_from(base: &Path, value: &str) -> PathBuf {
    let path = Path::new(value);
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        base.join(path)
    }
}

fn is_token(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub(crate) fn read_token(common: &Path) -> DiskIdentity {
    match fs::read_to_string(common.join(INCARNATION_FILE)) {
        Ok(text) => match text
            .strip_suffix("\r\n")
            .or_else(|| text.strip_suffix('\n'))
        {
            Some(token) if is_token(token) => DiskIdentity::Token(token.to_string(), None),
            _ => DiskIdentity::Unverifiable(IdentityFailure::git(format!(
                "{} is malformed",
                common.join(INCARNATION_FILE).display()
            ))),
        },
        Err(error) if error.kind() == ErrorKind::NotFound => DiskIdentity::NoToken(None),
        Err(error) => DiskIdentity::Unverifiable(IdentityFailure::git(error.to_string())),
    }
}

pub(crate) fn git_folder_identity_now(root: &str) -> Option<FolderIdentity> {
    if RegistryStore::canonical_mutation_root_now(root)
        .ok()
        .as_deref()
        != Some(root)
    {
        return None;
    }
    FolderIdentity::read_now(root)
}

fn git_identity_now(root: &str, common: &Path) -> DiskIdentity {
    match read_token(common) {
        DiskIdentity::NoToken(_) => DiskIdentity::NoToken(git_folder_identity_now(root)),
        DiskIdentity::Token(token, _) => DiskIdentity::Token(token, git_folder_identity_now(root)),
        disk => disk,
    }
}

fn disk_identity(root: &str) -> DiskIdentity {
    read_shared_root(root, RootReadKind::DiskIdentity, disk_identity_now)
        .unwrap_or_else(DiskIdentity::Unverifiable)
}

fn disk_identity_now(root: &str) -> DiskIdentity {
    match root_location_now(root) {
        Ok(RootLocation::Git(common)) => git_identity_now(root, &common),
        Ok(RootLocation::Folder(folder)) => DiskIdentity::Folder(folder),
        Err(reason) => DiskIdentity::Unverifiable(reason),
    }
}

/// What a read needs to know about checkouts on disk, read with no snapshot
/// held, so a slow or stalled disk never holds a reader connection. A query
/// looks checkouts up here; one it needs but that was not read beforehand (a
/// registered root it only learns from the snapshot) is recorded as missing,
/// read after the snapshot ends, and the query runs again.
#[derive(Default)]
pub(crate) struct Checkouts {
    read: std::collections::BTreeMap<String, Checkout>,
    missing: std::cell::RefCell<std::collections::BTreeSet<String>>,
    exact_folder_ids: bool,
}

#[derive(Clone)]
struct Checkout {
    identity: DiskIdentity,
    common: Option<CommonDirectory>,
    remotes: Result<Vec<GitRemote>, String>,
}

#[derive(Clone)]
struct CommonDirectory {
    path: PathBuf,
    file_id: Option<String>,
}

impl CommonDirectory {
    fn same_as(&self, other: &Self) -> bool {
        self.path == other.path
            && match (&self.file_id, &other.file_id) {
                (Some(left), Some(right)) => left == right,
                _ => true,
            }
    }
}

/// Shown only when a root's checkout still hasn't been read after the final
/// pass. Each pass reads the roots the previous snapshot named, so this needs
/// the registered roots to change between every pass.
const NOT_READ: &str = "checkout changed while it was being read; retry";

impl Checkouts {
    /// Facts for one checkout, read from disk now.
    pub(crate) fn of(root: &str) -> Self {
        let mut checkouts = Self::default();
        checkouts.probe(root);
        checkouts
    }

    /// Read one checkout's token and GitHub remotes from disk.
    pub(crate) fn probe(&mut self, root: &str) {
        self.read.entry(root.to_string()).or_insert_with(|| {
            read_shared_root(root, RootReadKind::Checkout, |root| {
                let (identity, common) = match root_location_now(root) {
                    Ok(RootLocation::Git(path)) => {
                        let identity = git_identity_now(root, &path);
                        let file_id = super::file_id(&path);
                        (identity, Some(CommonDirectory { path, file_id }))
                    }
                    Ok(RootLocation::Folder(folder)) => (DiskIdentity::Folder(folder), None),
                    Err(reason) => (DiskIdentity::Unverifiable(reason), None),
                };
                let remotes = match &common {
                    Some(common) => remotes_from_common(&common.path),
                    None => github_remotes_now(Path::new(root)),
                };
                Checkout {
                    identity,
                    common,
                    remotes,
                }
            })
            .unwrap_or_else(|failure| Checkout {
                remotes: Err(failure.message.clone()),
                identity: DiskIdentity::Unverifiable(failure),
                common: None,
            })
        });
    }

    fn identity(&self, root: &str) -> DiskIdentity {
        match self.read.get(root) {
            Some(checkout) => checkout.identity.clone(),
            None => {
                self.missing.borrow_mut().insert(root.to_string());
                DiskIdentity::Unverifiable(IdentityFailure::new(
                    IdentityReason::FolderUnreadable,
                    NOT_READ,
                ))
            }
        }
    }

    fn remotes(&self, root: &str) -> Result<Vec<GitRemote>, String> {
        match self.read.get(root) {
            Some(checkout) => checkout.remotes.clone(),
            None => {
                self.missing.borrow_mut().insert(root.to_string());
                Err(NOT_READ.to_string())
            }
        }
    }

    /// The token of the checkout at `root`, when it has a well-formed one.
    pub(crate) fn token(&self, root: &str) -> Option<String> {
        match self.identity(root) {
            DiskIdentity::Token(token, _) => Some(token),
            _ => None,
        }
    }

    fn shares_common_directory(&self, checkout: &str, registered: &str, token: &str) -> bool {
        // Looking up the registered token also queues an unprobed source for
        // the next read pass, outside the database snapshot.
        if self.token(registered).as_deref() != Some(token) {
            return false;
        }
        let common = |root| {
            self.read
                .get(root)
                .and_then(|checkout| checkout.common.as_ref())
        };
        common(checkout)
            .zip(common(registered))
            .is_some_and(|(left, right)| left.same_as(right))
    }

    pub(crate) fn take_missing(&mut self) -> std::collections::BTreeSet<String> {
        std::mem::take(self.missing.get_mut())
    }

    pub(crate) fn has_missing(&self) -> bool {
        !self.missing.borrow().is_empty()
    }
}

/// How many snapshots a read with checkouts takes at most. The second pass
/// reads the roots the first one found; only a root change between passes
/// needs another.
pub(crate) const CHECKOUT_PASSES: usize = 3;

impl RegistryStore {
    /// Run `query` in a read snapshot with checkout facts read from disk
    /// beforehand, never inside the snapshot. A pass that needed a checkout
    /// not read yet runs again once it has been read.
    pub(crate) fn read_with_checkouts<T>(
        &self,
        checkouts: &mut Checkouts,
        query: impl Fn(&Connection, &Checkouts) -> Result<T, RegistryError>,
    ) -> Result<T, RegistryError> {
        checkouts.exact_folder_ids = self.is_foreign();
        let mut passes = 0;
        loop {
            let reply = self.read(|conn| Ok(query(conn, checkouts)))??;
            passes += 1;
            let missing = checkouts.take_missing();
            if missing.is_empty() || passes == CHECKOUT_PASSES {
                return Ok(reply);
            }
            for root in missing {
                checkouts.probe(&root);
            }
        }
    }
}

/// Create the token file without replacing an existing one. If another writer
/// got there first, its token is the checkout's identity and is returned
/// instead.
fn create_token(common: &Path, token: &str) -> Result<String, String> {
    create_token_with(common, token, |file| {
        file.write_all(format!("{token}\n").as_bytes())
    })
}

/// The token is written to a file next to the final one, which gets its name
/// only once the content is on disk. A crash or a full disk therefore never
/// leaves an empty or partial token, which would block binding the checkout
/// until someone deleted the file.
fn create_token_with(
    common: &Path,
    token: &str,
    write: impl FnOnce(&mut fs::File) -> std::io::Result<()>,
) -> Result<String, String> {
    let path = common.join(INCARNATION_FILE);
    // Worktrees of one repository share this folder and can bind at the same
    // time; part of the random token keeps their staged files apart.
    let unique = &token[token.len().saturating_sub(16)..];
    let staged = common.join(format!("{INCARNATION_FILE}.{unique}.tmp"));
    let placed = fs::File::create(&staged)
        .and_then(|mut file| {
            write(&mut file)?;
            file.sync_all()
        })
        .and_then(|()| place_token(&staged, &path));
    // Nothing reads a staged file, so one that can't be removed is harmless.
    let _ = fs::remove_file(&staged);
    match placed {
        Ok(()) => {
            // On Windows, syncing the file is the strongest available step;
            // opening a directory for sync_all is not supported by std.
            #[cfg(unix)]
            fs::File::open(common)
                .and_then(|directory| directory.sync_all())
                .map_err(|error| format!("{}: {error}", common.display()))?;
            Ok(token.to_string())
        }
        Err(error) if error.kind() == ErrorKind::AlreadyExists => match read_token(common) {
            DiskIdentity::Token(existing, _) => Ok(existing),
            DiskIdentity::NoToken(_) => Err(format!("{} vanished while binding", path.display())),
            DiskIdentity::Unverifiable(reason) => Err(reason.message),
            DiskIdentity::Folder(_) => unreachable!("read_token only reads Git tokens"),
        },
        Err(error) => Err(format!("{}: {error}", path.display())),
    }
}

/// Give a fully written token its final name, or fail with `AlreadyExists`.
fn place_token(staged: &Path, path: &Path) -> std::io::Result<()> {
    match fs::hard_link(staged, path) {
        Ok(()) => return Ok(()),
        Err(error) if error.kind() == ErrorKind::AlreadyExists => return Err(error),
        Err(_) => {}
    }
    // Some drives, exFAT ones for example, have no hard links. Renaming is
    // atomic there too but would replace an existing token, so look first.
    match path.symlink_metadata() {
        Ok(_) => Err(ErrorKind::AlreadyExists.into()),
        Err(error) if error.kind() == ErrorKind::NotFound => fs::rename(staged, path),
        Err(error) => Err(error),
    }
}

/// GitHub remotes from the checkout's git config: `[remote "<name>"]` sections
/// whose `url` names github.com. Other hosts are left out; the reply's remote
/// shape is GitHub's owner/repo.
pub(crate) fn github_remotes(root: &Path) -> Result<Vec<GitRemote>, String> {
    if let Some(root) = root.to_str() {
        return read_shared_root(root, RootReadKind::GithubRemotes, |root| {
            github_remotes_now(Path::new(root))
        })
        .map_err(|failure| failure.message)?;
    }
    let path = root.to_path_buf();
    read_root(&root.to_string_lossy(), move |_| github_remotes_now(&path))
        .map_err(|failure| failure.message)?
}

pub(crate) fn github_remotes_now(root: &Path) -> Result<Vec<GitRemote>, String> {
    let Ok(common) = git_common_dir(root) else {
        return Ok(Vec::new());
    };
    remotes_from_common(&common)
}

fn remotes_from_common(common: &Path) -> Result<Vec<GitRemote>, String> {
    let config = fs::read_to_string(common.join("config")).map_err(|error| error.to_string())?;
    let mut remotes = Vec::new();
    let mut current: Option<String> = None;
    for line in config.lines() {
        let line = line.trim();
        if line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        if line.starts_with('[') {
            current = line
                .strip_prefix("[remote \"")
                .and_then(|rest| rest.strip_suffix("\"]"))
                .map(str::to_string);
            continue;
        }
        let (Some(name), Some((key, value))) = (current.as_ref(), line.split_once('=')) else {
            continue;
        };
        if key.trim() != "url" {
            continue;
        }
        if let Some((owner, repo)) = parse_github_url(value.trim()) {
            remotes.push(GitRemote {
                name: name.clone(),
                owner,
                repo,
                owned: name == "origin",
            });
        }
    }
    remotes.sort_by(|a, b| a.name.cmp(&b.name));
    remotes.dedup();
    Ok(remotes)
}

/// The path of an `https://` or `http://` URL on github.com. The URL may carry
/// a user name or token before the host (`https://<name>@github.com/...`); it is
/// dropped here, so a credential never reaches a stored root key or a reply.
fn github_http_path(url: &str) -> Option<&str> {
    let rest = url
        .strip_prefix("https://")
        .or_else(|| url.strip_prefix("http://"))?;
    // Split off the path first: an `@` after the first `/` belongs to the path
    // and must not make another host look like github.com.
    let (authority, path) = rest.split_once('/')?;
    let host = match authority.split_once('@') {
        Some((userinfo, host)) => {
            let malformed =
                |c: char| matches!(c, '?' | '#' | '\\') || c.is_whitespace() || c.is_control();
            if userinfo.is_empty() || userinfo.contains(malformed) {
                return None;
            }
            // A second `@` stays in the host, which then isn't github.com.
            host
        }
        None => authority,
    };
    (host == "github.com").then_some(path)
}

pub(crate) fn parse_github_url(url: &str) -> Option<(String, String)> {
    let rest = url
        .strip_prefix("git@github.com:")
        .or_else(|| url.strip_prefix("ssh://git@github.com/"))
        .or_else(|| github_http_path(url))?;
    let rest = rest.trim_end_matches('/');
    let rest = rest.strip_suffix(".git").unwrap_or(rest);
    let (owner, repo) = rest.split_once('/')?;
    (!owner.is_empty() && !repo.is_empty() && !repo.contains('/'))
        .then(|| (owner.to_string(), repo.to_string()))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct BindingRow {
    pub(crate) project_id: String,
    pub(crate) incarnation: String,
    pub(crate) epoch: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) folder: Option<FolderIdentity>,
}

impl BindingRow {
    pub(crate) fn matches_disk(&self, disk: &DiskIdentity, exact_folder_ids: bool) -> bool {
        match (disk, &self.folder) {
            (DiskIdentity::Token(token, _), None) => *token == self.incarnation,
            (
                DiskIdentity::Folder(current) | DiskIdentity::NoToken(Some(current)),
                Some(stored),
            ) => matches_folder(current, stored, exact_folder_ids),
            (DiskIdentity::Token(token, Some(current)), Some(stored)) => {
                *token == self.incarnation && matches_folder(current, stored, exact_folder_ids)
            }
            _ => false,
        }
    }
}

fn matches_folder(current: &FolderIdentity, stored: &FolderIdentity, exact: bool) -> bool {
    let volume = if exact {
        None
    } else {
        stored.volume_uuid.as_deref()
    };
    current.matches(&stored.file_id, volume)
}

pub(crate) fn active_binding(
    conn: &Connection,
    root: &str,
) -> rusqlite::Result<Option<BindingRow>> {
    conn.query_row(
        "SELECT project_id, incarnation, registration_epoch, file_id, volume_uuid FROM root_binding WHERE canonical_root = ?1",
        [root],
        |row| {
            let file_id: Option<String> = row.get(3)?;
            let volume_uuid = row.get(4)?;
            Ok(BindingRow {
                project_id: row.get(0)?,
                incarnation: row.get(1)?,
                epoch: row.get(2)?,
                folder: file_id.map(|file_id| FolderIdentity { file_id, volume_uuid }),
            })
        },
    )
    .optional()
}

pub(crate) fn approval_for(conn: &Connection, epoch: &str) -> rusqlite::Result<Approval> {
    let seq = conn
        .query_row(
            "SELECT approved_seq FROM root_approval WHERE registration_epoch = ?1",
            [epoch],
            |row| row.get::<_, i64>(0),
        )
        .optional()?;
    Ok(match seq {
        Some(seq) => Approval {
            state: "approved",
            journal_seq: Some(seq),
        },
        None => unapproved(),
    })
}

fn unapproved() -> Approval {
    Approval {
        state: "unapproved",
        journal_seq: None,
    }
}

/// The record for one registered root, with its identity checked against the
/// checkout facts read from disk.
fn root_record(
    conn: &Connection,
    root: &str,
    checkouts: &Checkouts,
) -> rusqlite::Result<RootRecord> {
    // The same marking `ownership::root_remotes` applies, over remotes read
    // before the snapshot instead of from disk inside it.
    let (remotes, remotes_error) = match checkouts.remotes(root) {
        Ok(mut remotes) => {
            let names = super::ownership::effective_owned_names(conn, root)?;
            for remote in &mut remotes {
                remote.owned = names.contains(&remote.name);
            }
            (remotes, None)
        }
        Err(error) => (Vec::new(), Some(error)),
    };
    let root_key = crate::root_keys::mapped_key(conn, root)?;
    let root_key_mismatch = root_key
        .as_ref()
        .map(|key| crate::root_keys::mismatch(key, &remotes));
    let binding = active_binding(conn, root)?;
    let disk = checkouts.identity(root);
    let (identity, binding) = match (binding, &disk) {
        (None, DiskIdentity::Unverifiable(_)) => ("unverifiable", None),
        (None, _) => ("unbound", None),
        (Some(_), DiskIdentity::Unverifiable(_)) => ("unverifiable", None),
        (Some(bound), DiskIdentity::Folder(_)) if bound.folder.is_none() => ("unverifiable", None),
        (Some(bound), disk) if bound.matches_disk(disk, checkouts.exact_folder_ids) => {
            ("bound", Some(bound))
        }
        (Some(_), _) => ("replaced", None),
    };
    let approval = match &binding {
        Some(bound) => approval_for(conn, &bound.epoch)?,
        None => unapproved(),
    };
    let needs_git_upgrade = !checkouts.exact_folder_ids
        && binding.as_ref().is_some_and(|bound| bound.folder.is_some())
        && matches!(disk, DiskIdentity::NoToken(_) | DiskIdentity::Token(..));
    let timed_out = matches!(&disk, DiskIdentity::Unverifiable(failure) if failure.timed_out);
    Ok(RootRecord {
        root: root.to_string(),
        replaced_roots: crate::relocate_root::replaced_roots(conn, root)?,
        remotes,
        remotes_error,
        root_key,
        root_key_mismatch,
        incarnation: binding.as_ref().map(|bound| Incarnation {
            kind: "token",
            value: bound.incarnation.clone(),
        }),
        registration_epoch: binding.map(|bound| bound.epoch),
        registration_revision: None,
        identity,
        timed_out,
        approval,
        file_id: None,
        needs_git_upgrade,
    })
}

/// Records for every local root of a project, in root order.
pub(crate) fn root_records(
    conn: &Connection,
    project_id: &str,
    checkouts: &Checkouts,
) -> rusqlite::Result<Vec<RootRecord>> {
    let mut statement = conn.prepare(
        "SELECT canonical_root FROM project_root WHERE project_id = ?1 ORDER BY canonical_root",
    )?;
    let roots = statement
        .query_map([project_id], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    roots
        .iter()
        .map(|root| root_record(conn, root, checkouts))
        .collect()
}

/// A worktree inside an attached container. It carries its source root's
/// binding only when the container was attached under that root's current
/// epoch and the worktree reaches the same repository.
fn worktree_record(
    conn: &Connection,
    worktree: &str,
    source_root: Option<&str>,
    attached_epoch: Option<&str>,
    checkouts: &Checkouts,
) -> rusqlite::Result<RootRecord> {
    let names = super::ownership::effective_owned_names(conn, source_root.unwrap_or(worktree))?;
    let (mut remotes, remotes_error) = match checkouts.remotes(worktree) {
        Ok(remotes) => (remotes, None),
        Err(error) => (Vec::new(), Some(error)),
    };
    for remote in &mut remotes {
        remote.owned = names.contains(&remote.name);
    }
    let none = |identity, timed_out| RootRecord {
        root: worktree.to_string(),
        replaced_roots: Vec::new(),
        remotes: remotes.clone(),
        remotes_error: remotes_error.clone(),
        root_key: None,
        root_key_mismatch: None,
        incarnation: None,
        registration_epoch: None,
        registration_revision: None,
        identity,
        timed_out,
        approval: unapproved(),
        file_id: None,
        needs_git_upgrade: false,
    };
    let (Some(source), Some(epoch)) = (source_root, attached_epoch) else {
        return Ok(none("unbound", false));
    };
    let Some(bound) = active_binding(conn, source)? else {
        return Ok(none("retired", false));
    };
    if bound.epoch != epoch {
        return Ok(none("retired", false));
    }
    match checkouts.identity(worktree) {
        DiskIdentity::Token(token, _) if bound.folder.is_none() && token == bound.incarnation => {}
        DiskIdentity::Unverifiable(failure) => {
            return Ok(none("unverifiable", failure.timed_out));
        }
        _ => return Ok(none("replaced", false)),
    }
    let approval = approval_for(conn, &bound.epoch)?;
    Ok(RootRecord {
        root: worktree.to_string(),
        replaced_roots: Vec::new(),
        remotes,
        remotes_error,
        root_key: None,
        root_key_mismatch: None,
        incarnation: Some(Incarnation {
            kind: "token",
            value: bound.incarnation,
        }),
        registration_epoch: Some(bound.epoch),
        registration_revision: None,
        identity: "bound",
        timed_out: false,
        approval,
        file_id: None,
        needs_git_upgrade: false,
    })
}

fn binding_status(
    conn: &Connection,
    binding: &ExecutionBinding,
    checkouts: &Checkouts,
) -> rusqlite::Result<&'static str> {
    if let Some(bound) = active_binding(conn, &binding.root)? {
        if bound.epoch == binding.registration_epoch && bound.incarnation == binding.incarnation {
            return Ok(match checkouts.identity(&binding.root) {
                disk if bound.matches_disk(&disk, checkouts.exact_folder_ids) => "active",
                DiskIdentity::Unverifiable(_) => "unknown",
                DiskIdentity::Folder(_) if bound.folder.is_none() => "unknown",
                _ => "replaced",
            });
        }
    }
    let retired = conn
        .query_row(
            "SELECT canonical_root, incarnation, reason FROM retired_binding WHERE registration_epoch = ?1",
            [&binding.registration_epoch],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            },
        )
        .optional()?;
    Ok(match retired {
        Some((root, incarnation, reason))
            if root == binding.root && incarnation == binding.incarnation =>
        {
            if reason == "replaced" {
                "replaced"
            } else {
                "retired"
            }
        }
        _ => "unknown",
    })
}

/// Retire every active binding of a project, as part of the journal entry that
/// removes it. Approvals go with their epoch.
pub(crate) fn retire_project_bindings(
    tx: &Transaction<'_>,
    project_id: &str,
    seq: i64,
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO retired_binding (registration_epoch, canonical_root, project_id, incarnation, reason, retired_seq)
         SELECT registration_epoch, canonical_root, project_id, incarnation, 'removed', ?2
         FROM root_binding WHERE project_id = ?1",
        params![project_id, seq],
    )?;
    tx.execute(
        "DELETE FROM root_approval WHERE registration_epoch IN
         (SELECT registration_epoch FROM root_binding WHERE project_id = ?1)",
        [project_id],
    )?;
    tx.execute(
        "DELETE FROM root_binding WHERE project_id = ?1",
        [project_id],
    )?;
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct BindPayload {
    canonical_root: String,
    project_id: String,
    incarnation: String,
    pub(crate) registration_epoch: String,
    /// The epoch this binding replaced, when the checkout on disk changed.
    #[serde(default)]
    replaced_epoch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    folder: Option<FolderIdentity>,
}

pub(crate) fn public_binding_payload(op: &str, payload: String) -> String {
    let Ok(mut value) = serde_json::from_str::<Value>(&payload) else {
        return payload;
    };
    let binding = if matches!(op, "attach_root" | crate::relocate_root::OP) {
        value.get_mut("binding")
    } else {
        Some(&mut value)
    };
    if binding
        .and_then(Value::as_object_mut)
        .and_then(|binding| binding.remove("folder"))
        .is_some()
    {
        value.to_string()
    } else {
        payload
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PreparedBinding {
    pub(crate) root: String,
    incarnation: String,
    epoch: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    folder: Option<FolderIdentity>,
}

impl PreparedBinding {
    pub(crate) fn still_present(&self) -> bool {
        self.check_presence().unwrap_or(false)
    }

    fn check_presence(&self) -> Result<bool, IdentityFailure> {
        match (&self.folder, disk_identity(&self.root)) {
            (_, DiskIdentity::Unverifiable(failure)) => Err(failure),
            (None, DiskIdentity::Token(token, _)) => Ok(token == self.incarnation),
            // Before writing a prepared binding, require the same on-disk
            // identity as when it was prepared, like a workspace approval prompt.
            (Some(expected), DiskIdentity::Folder(current)) => Ok(*expected == current),
            _ => Ok(false),
        }
    }

    pub(crate) fn payload(&self, project_id: &str, replaced_epoch: Option<String>) -> BindPayload {
        BindPayload {
            canonical_root: self.root.clone(),
            project_id: project_id.into(),
            incarnation: self.incarnation.clone(),
            registration_epoch: self.epoch.clone(),
            replaced_epoch,
            folder: self.folder.clone(),
        }
    }

    pub(crate) fn write(
        &self,
        tx: &Transaction<'_>,
        project_id: &str,
        actor: &str,
        principal: &str,
    ) -> Result<Option<(i64, Value)>, RegistryError> {
        self.write_at(tx, project_id, actor, principal, super::now_unix_millis())
    }

    pub(crate) fn write_at(
        &self,
        tx: &Transaction<'_>,
        project_id: &str,
        actor: &str,
        principal: &str,
        now: i64,
    ) -> Result<Option<(i64, Value)>, RegistryError> {
        self.write_binding(tx, project_id, actor, principal, now, false)
    }

    fn write_binding(
        &self,
        tx: &Transaction<'_>,
        project_id: &str,
        actor: &str,
        principal: &str,
        now: i64,
        explicit_rebind: bool,
    ) -> Result<Option<(i64, Value)>, RegistryError> {
        let current = active_binding(tx, &self.root)?;
        if !explicit_rebind
            && self.folder.is_some()
            && current.as_ref().is_some_and(|bound| bound.folder.is_none())
        {
            return Err(IdentityFailure::git_became_plain().refusal(&self.root));
        }
        let disk = match &self.folder {
            Some(folder) => DiskIdentity::Folder(folder.clone()),
            None => DiskIdentity::Token(self.incarnation.clone(), None),
        };
        if current
            .as_ref()
            .is_some_and(|bound| bound.project_id == project_id && bound.matches_disk(&disk, false))
        {
            return Ok(None);
        }
        let payload = self.payload(project_id, current.map(|bound| bound.epoch));
        let value = serde_json::to_value(&payload)
            .map_err(|error| domain("encode_failed", error.to_string()))?;
        let seq = super::mutations::append(tx, "bind_root", &value, actor, None, now, principal)?;
        apply_bind(tx, &payload, seq)?;
        Ok(Some((seq, value)))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ApprovalPayload {
    canonical_root: String,
    registration_epoch: String,
}

pub(crate) fn approve_in(
    tx: &Transaction<'_>,
    root: &str,
    epoch: &str,
    actor: &str,
    principal: &str,
    now: i64,
) -> Result<Option<(i64, Value)>, RegistryError> {
    if approval_for(tx, epoch)?.journal_seq.is_some() {
        return Ok(None);
    }
    let payload = json!(ApprovalPayload {
        canonical_root: root.to_owned(),
        registration_epoch: epoch.to_owned(),
    });
    let seq = super::mutations::append(tx, "approve_root", &payload, actor, None, now, principal)?;
    replay_binding_op(tx, seq, "approve_root", &payload)?;
    Ok(Some((seq, payload)))
}

pub(crate) fn apply_bind(
    tx: &Transaction<'_>,
    payload: &BindPayload,
    seq: i64,
) -> rusqlite::Result<()> {
    if let Some(old) = &payload.replaced_epoch {
        tx.execute(
            "INSERT INTO retired_binding (registration_epoch, canonical_root, project_id, incarnation, reason, retired_seq)
             SELECT registration_epoch, canonical_root, project_id, incarnation, 'replaced', ?2
             FROM root_binding WHERE registration_epoch = ?1",
            params![old, seq],
        )?;
        tx.execute(
            "DELETE FROM root_approval WHERE registration_epoch = ?1",
            [old],
        )?;
        tx.execute(
            "DELETE FROM root_binding WHERE registration_epoch = ?1",
            [old],
        )?;
    }
    tx.execute(
        "INSERT INTO root_binding (canonical_root, project_id, incarnation, registration_epoch, bound_seq, file_id, volume_uuid)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            payload.canonical_root,
            payload.project_id,
            payload.incarnation,
            payload.registration_epoch,
            seq,
            payload.folder.as_ref().map(|folder| folder.file_id.as_str()),
            payload.folder.as_ref().and_then(|folder| folder.volume_uuid.as_deref()),
        ],
    )?;
    Ok(())
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct IdentityUpdate {
    root: String,
    epoch: String,
    file_id: String,
    volume_uuid: String,
}

impl IdentityUpdate {
    fn apply(&self, tx: &Transaction<'_>) -> rusqlite::Result<()> {
        tx.execute(
            "UPDATE root_binding SET file_id=?1, volume_uuid=?2
             WHERE canonical_root=?3 AND registration_epoch=?4 AND file_id IS NOT NULL",
            params![self.file_id, self.volume_uuid, self.root, self.epoch],
        )?;
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct PlainToGitUpgrade {
    root: String,
    epoch: String,
    incarnation: String,
}

impl PlainToGitUpgrade {
    fn apply(&self, tx: &Transaction<'_>) -> rusqlite::Result<()> {
        tx.execute(
            "UPDATE root_binding SET incarnation=?1, file_id=NULL, volume_uuid=NULL
             WHERE canonical_root=?2 AND registration_epoch=?3 AND file_id IS NOT NULL",
            params![self.incarnation, self.root, self.epoch],
        )?;
        Ok(())
    }
}

pub(crate) struct IdentityCandidate {
    root: String,
    epoch: String,
    stored: FolderIdentity,
}

pub(crate) fn identity_candidates(conn: &Connection) -> rusqlite::Result<Vec<IdentityCandidate>> {
    let mut statement = conn.prepare(
        "SELECT canonical_root, registration_epoch, file_id, volume_uuid FROM root_binding
         WHERE file_id IS NOT NULL ORDER BY canonical_root",
    )?;
    let rows = statement
        .query_map([], |row| {
            Ok(IdentityCandidate {
                root: row.get(0)?,
                epoch: row.get(1)?,
                stored: FolderIdentity {
                    file_id: row.get(2)?,
                    volume_uuid: row.get(3)?,
                },
            })
        })?
        .collect();
    rows
}

impl IdentityCandidate {
    pub(crate) fn observe(&self) -> Option<FolderIdentity> {
        match root_location(&self.root) {
            Ok(RootLocation::Folder(folder)) if folder.refreshed_volume(&self.stored).is_some() => {
                Some(folder)
            }
            _ => None,
        }
    }

    pub(crate) fn apply(
        &self,
        tx: &Transaction<'_>,
        current: FolderIdentity,
        now: i64,
    ) -> rusqlite::Result<()> {
        let Some(volume_uuid) = current.refreshed_volume(&self.stored).map(str::to_owned) else {
            return Ok(());
        };
        if !active_binding(tx, &self.root)?.is_some_and(|binding| {
            binding.epoch == self.epoch && binding.folder.as_ref() == Some(&self.stored)
        }) {
            return Ok(());
        }
        let update = IdentityUpdate {
            root: self.root.clone(),
            epoch: self.epoch.clone(),
            file_id: current.file_id,
            volume_uuid,
        };
        super::mutations::append(
            tx,
            UPDATE_IDENTITY,
            &json!(update),
            "entorhinal",
            None,
            now,
            "entorhinal",
        )?;
        update.apply(tx)
    }
}

/// Replay one binding journal entry. Returns false for ops this module does not
/// own, so the caller replays those itself.
pub(crate) fn replay_binding_op(
    tx: &Transaction<'_>,
    seq: i64,
    op: &str,
    value: &Value,
) -> rusqlite::Result<bool> {
    let decode =
        |error: serde_json::Error| rusqlite::Error::ToSqlConversionFailure(Box::new(error));
    match op {
        "bind_root" => {
            let payload: BindPayload = serde_json::from_value(value.clone()).map_err(decode)?;
            apply_bind(tx, &payload, seq)?;
        }
        UPDATE_IDENTITY => {
            let update: IdentityUpdate = serde_json::from_value(value.clone()).map_err(decode)?;
            update.apply(tx)?;
        }
        UPGRADE_PLAIN_TO_GIT => {
            let upgrade: PlainToGitUpgrade =
                serde_json::from_value(value.clone()).map_err(decode)?;
            upgrade.apply(tx)?;
        }
        "approve_root" => {
            let payload: ApprovalPayload = serde_json::from_value(value.clone()).map_err(decode)?;
            tx.execute(
                "INSERT OR IGNORE INTO root_approval (registration_epoch, approved_seq) VALUES (?1, ?2)",
                params![payload.registration_epoch, seq],
            )?;
        }
        // The preceding root events already replayed the approvals.
        crate::folder_approval::APPROVE_PROJECTS => {}
        "unapprove_root" => {
            let payload: ApprovalPayload = serde_json::from_value(value.clone()).map_err(decode)?;
            tx.execute(
                "DELETE FROM root_approval WHERE registration_epoch = ?1",
                [payload.registration_epoch],
            )?;
        }
        _ => return Ok(false),
    }
    Ok(true)
}

/// What `bind_unbound_roots` did with each root it looked at.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct BindReport {
    pub root: String,
    /// `bound`, or the refusal code.
    pub outcome: String,
}

#[derive(Default)]
pub struct StartupBindPass {
    pub entries: Vec<BindReport>,
    pub retry: Option<StartupBindingRetries>,
}

/// A retry is tied to the registrations and store that were read on startup.
/// Keeping the queue does not keep either SQLite connection open.
pub struct StartupBindingRetries {
    store: std::sync::Weak<crate::store_damage::Database>,
    roots: Vec<StartupRoot>,
}

struct StartupRoot {
    root: String,
    project: String,
    added: Option<i64>,
    prepared: Option<PreparedBinding>,
}

impl StartupRoot {
    fn is_current(&self, conn: &Connection) -> rusqlite::Result<bool> {
        conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM project_root pr WHERE canonical_root=?1
             AND project_id=?2 AND added_at IS ?3 AND NOT EXISTS
             (SELECT 1 FROM root_binding WHERE canonical_root=pr.canonical_root))",
            params![self.root, self.project, self.added],
            |row| row.get(0),
        )
    }
}

pub(crate) fn prepare_binding(
    root: &str,
    ids: &IdSource,
) -> Result<PreparedBinding, RegistryError> {
    prepare_binding_checked(root, ids).map_err(|error| error.refusal(root))
}

enum PrepareBindingError {
    Identity(IdentityFailure),
    Registry(RegistryError),
}

impl PrepareBindingError {
    fn refusal(self, root: &str) -> RegistryError {
        match self {
            Self::Identity(failure) => failure.refusal(root),
            Self::Registry(error) => error,
        }
    }
}

fn prepare_binding_checked(
    root: &str,
    ids: &IdSource,
) -> Result<PreparedBinding, PrepareBindingError> {
    use PrepareBindingError::{Identity, Registry};
    let (disk, common) =
        read_shared_root(
            root,
            RootReadKind::BindingIdentity,
            |root| match root_location_now(root) {
                Ok(RootLocation::Git(common)) => (read_token(&common), Some(common)),
                Ok(RootLocation::Folder(folder)) => (DiskIdentity::Folder(folder), None),
                Err(failure) => (DiskIdentity::Unverifiable(failure), None),
            },
        )
        .map_err(Identity)?;
    let (incarnation, folder) = match disk {
        DiskIdentity::Token(token, _) => (token, None),
        DiskIdentity::NoToken(_) => {
            let common = common.expect("the absence of a token was checked in a Git directory");
            let token = ids.hex(32).map_err(Registry)?;
            let token = read_root(root, move |_| create_token(&common, &token))
                .map_err(Identity)?
                .map_err(|reason| Identity(IdentityFailure::git(reason)))?;
            (token, None)
        }
        DiskIdentity::Folder(folder) => (ids.hex(32).map_err(Registry)?, Some(folder)),
        DiskIdentity::Unverifiable(failure) => return Err(Identity(failure)),
    };
    Ok(PreparedBinding {
        root: root.into(),
        incarnation,
        epoch: ids.hex(16).map_err(Registry)?,
        folder,
    })
}

impl RegistryStore {
    /// Keep a plain root's epoch and approval when it becomes a Git checkout
    /// in place. A foreign store can recognize the original folder by its exact
    /// file ID on reads but never creates a token.
    pub fn upgrade_plain_roots_to_git(&self, deadline: Instant) -> Result<(), RegistryError> {
        if self.is_foreign() || Instant::now() >= deadline {
            return Ok(());
        }
        let roots: Vec<String> = self.read(|conn| {
            let mut statement = conn.prepare(
                "SELECT canonical_root FROM root_binding WHERE file_id IS NOT NULL ORDER BY canonical_root",
            )?;
            let roots = statement.query_map([], |row| row.get::<_, String>(0))?;
            roots.collect()
        })?;
        let mut failure = None;
        for root in roots {
            if self.is_foreign() || Instant::now() >= deadline {
                break;
            }
            if let Err(error) = self.upgrade_plain_root_to_git(&root, Some(deadline)) {
                failure.get_or_insert(error);
            }
        }
        failure.map_or(Ok(()), Err)
    }

    pub(crate) fn upgrade_plain_root_to_git(
        &self,
        root: &str,
        deadline: Option<Instant>,
    ) -> Result<(), RegistryError> {
        if self.is_foreign() {
            return Ok(());
        }
        let Some(bound) = self
            .read(|conn| active_binding(conn, root))?
            .filter(|bound| bound.folder.is_some())
        else {
            return Ok(());
        };
        let disk_binding = bound.clone();
        let store = self.clone();
        let probe = read_root_until(root, deadline, move |root| -> Result<bool, String> {
            let Ok(RootLocation::Git(common)) = root_location_now(root) else {
                return Ok(false);
            };
            let disk = git_identity_now(root, &common);
            if !disk_binding.matches_disk(&disk, false)
                || store.is_foreign()
                || deadline.is_some_and(|until| Instant::now() >= until)
            {
                return Ok(false);
            }
            // If an earlier attempt wrote the token but did not commit, only
            // our own incarnation and the original folder can finish it.
            if matches!(disk, DiskIdentity::Token(..)) {
                return Ok(true);
            }
            let token = create_token(&common, &disk_binding.incarnation)?;
            Ok(token == disk_binding.incarnation
                && matches!(root_location_now(root), Ok(RootLocation::Git(current)) if current == common)
                && matches!(git_identity_now(root, &common), disk @ DiskIdentity::Token(..)
                    if disk_binding.matches_disk(&disk, false)))
        });
        match probe {
            Ok(Ok(true)) => {}
            Ok(Ok(false)) | Err(_) => return Ok(()),
            Ok(Err(reason)) => return Err(IdentityFailure::git(reason).refusal(root)),
        }
        self.db
            .with_conn_fenced(|tx| {
                if self.is_foreign()
                    || deadline.is_some_and(|until| Instant::now() >= until)
                    || active_binding(tx, root)?.as_ref() != Some(&bound)
                {
                    return Ok(());
                }
                let upgrade = PlainToGitUpgrade {
                    root: root.into(),
                    epoch: bound.epoch,
                    incarnation: bound.incarnation,
                };
                super::mutations::append(
                    tx,
                    UPGRADE_PLAIN_TO_GIT,
                    &json!(upgrade),
                    "entorhinal",
                    None,
                    super::now_unix_millis(),
                    "entorhinal",
                )?;
                upgrade.apply(tx)
            })
            .map_err(RegistryError::Store)
    }

    pub fn prepare_hub_binding(&self, root: &str) -> Result<PreparedBinding, RegistryError> {
        prepare_binding(root, &self.ids)
    }
    #[cfg(test)]
    pub(crate) fn use_sequential_ids(&mut self) {
        self.ids = std::sync::Arc::new(IdSource::Sequence(AtomicU64::new(0)));
    }

    pub fn bind_root(&self, canonical_root: &str, actor: &str) -> Result<Vec<u8>, RegistryError> {
        self.with_principal("entorhinal")
            .bind_root(canonical_root, actor)
    }

    /// Repair a registered root's checkout identity without approving it.
    pub fn rebind_root(&self, root: &str, actor: &str) -> Result<Vec<u8>, RegistryError> {
        self.with_principal("entorhinal").rebind_root(root, actor)
    }

    pub fn bind_unbound_roots(&self, actor: &str) -> Result<Vec<BindReport>, RegistryError> {
        self.with_principal("entorhinal").bind_unbound_roots(actor)
    }

    /// Bind roots left unbound when startup published the store. A concurrent
    /// request that changed the registration or supplied a binding wins.
    pub fn bind_startup_roots(&self, deadline: Instant) -> Result<StartupBindPass, RegistryError> {
        if self.is_foreign() {
            return Ok(StartupBindPass::default());
        }
        let roots = self.read(|conn| {
            let mut statement = conn.prepare(
                "SELECT pr.canonical_root, pr.project_id, pr.added_at FROM project_root pr
                 LEFT JOIN root_binding rb ON rb.canonical_root = pr.canonical_root
                 WHERE rb.canonical_root IS NULL ORDER BY pr.canonical_root",
            )?;
            let rows = statement
                .query_map([], |row| {
                    Ok(StartupRoot {
                        root: row.get(0)?,
                        project: row.get(1)?,
                        added: row.get(2)?,
                        prepared: None,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>();
            rows
        })?;
        self.bind_startup_pass(roots, deadline, false)
    }

    /// Retry the timed-out registrations without probing unrelated roots.
    pub fn retry_startup_roots(
        &self,
        retry: StartupBindingRetries,
        deadline: Instant,
    ) -> Result<StartupBindPass, RegistryError> {
        if self.is_foreign() || !retry.store.ptr_eq(&Arc::downgrade(&self.db)) {
            return Ok(StartupBindPass::default());
        }
        self.bind_startup_pass(retry.roots, deadline, true)
    }

    fn bind_startup_pass(
        &self,
        roots: Vec<StartupRoot>,
        deadline: Instant,
        retrying: bool,
    ) -> Result<StartupBindPass, RegistryError> {
        let mut entries = Vec::new();
        let mut pending = Vec::new();
        let mut roots = roots.into_iter();
        while let Some(mut root) = roots.next() {
            if self.is_foreign() {
                pending.clear();
                break;
            }
            if Instant::now() >= deadline {
                // Slow folders can use up the whole pass. The ones behind them
                // were never looked at, so they are tried again as well.
                pending.push(root);
                pending.extend(roots);
                break;
            }
            // A root may have been removed or bound during the backoff. Check
            // before touching the filesystem, then again at the actual write.
            if retrying && !self.read(|conn| root.is_current(conn))? {
                continue;
            }
            let mut timed_out = false;
            let outcome = match self.bind_startup_root(&mut root, deadline) {
                Ok(true) => "bound".to_owned(),
                Ok(false) => continue,
                Err(error) => {
                    timed_out = matches!(&error, PrepareBindingError::Identity(failure) if failure.timed_out);
                    match error.refusal(&root.root) {
                        RegistryError::Domain { code, .. } => code,
                        error => return Err(error),
                    }
                }
            };
            entries.push(BindReport {
                root: root.root.clone(),
                outcome,
            });
            if timed_out {
                pending.push(root);
            }
        }
        Ok(StartupBindPass {
            entries,
            retry: (!pending.is_empty()).then(|| StartupBindingRetries {
                store: Arc::downgrade(&self.db),
                roots: pending,
            }),
        })
    }

    fn bind_startup_root(
        &self,
        root: &mut StartupRoot,
        deadline: Instant,
    ) -> Result<bool, PrepareBindingError> {
        let binding = match root.prepared.take() {
            Some(binding) => binding,
            None => prepare_binding_checked(&root.root, &self.ids)?,
        };
        match binding.check_presence() {
            Ok(true) => {}
            Err(failure) if failure.timed_out => {
                // Compare with the identity already read, so a replacement
                // during the backoff does not become the folder we bind.
                root.prepared = Some(binding);
                return Err(PrepareBindingError::Identity(failure));
            }
            _ => {
                return Err(PrepareBindingError::Identity(IdentityFailure::new(
                    IdentityReason::FolderPathChanged,
                    "the project folder changed while linking it; retry",
                )))
            }
        }
        let mut bound = false;
        self.with_principal("entorhinal")
            .mutation("bind_root", None, |tx| {
                if self.is_foreign() || Instant::now() >= deadline || !root.is_current(tx)? {
                    return Ok(Action {
                        changed: false,
                        seq: None,
                        value: Value::Null,
                        payload: Value::Null,
                    });
                }
                let (seq, payload) = binding
                    .write_binding(
                        tx,
                        &root.project,
                        "entorhinal",
                        "entorhinal",
                        super::now_unix_millis(),
                        false,
                    )?
                    .expect("the current registration has no binding");
                bound = true;
                Ok(Action {
                    changed: true,
                    seq: Some(seq),
                    value: json!(null),
                    payload,
                })
            })
            .map_err(PrepareBindingError::Registry)?;
        Ok(bound)
    }

    pub fn approve_root(
        &self,
        canonical_root: &str,
        actor: &str,
    ) -> Result<Vec<u8>, RegistryError> {
        self.with_principal("entorhinal")
            .approve_root(canonical_root, actor)
    }

    pub fn unapprove_root(
        &self,
        canonical_root: &str,
        actor: &str,
    ) -> Result<Vec<u8>, RegistryError> {
        self.with_principal("entorhinal")
            .unapprove_root(canonical_root, actor)
    }
}

impl super::JournalWriter<'_> {
    /// Only a replaced or never-bound checkout needs repair. An intact binding
    /// keeps its epoch and approval, and unreadable identity must not be guessed.
    pub fn rebind_root(&self, root: &str, actor: &str) -> Result<Vec<u8>, RegistryError> {
        let root = canonical_query_path(Path::new(root))?.0;
        let mut checkouts = Checkouts::of(&root);
        let registered = self.read_with_checkouts(&mut checkouts, |conn, checkouts| {
            let project_id = conn
                .query_row(
                    "SELECT project_id FROM project_root WHERE canonical_root = ?1",
                    [&root],
                    |row| row.get::<_, String>(0),
                )
                .optional()?;
            Ok(project_id
                .map(|project_id| {
                    Ok::<_, rusqlite::Error>((
                        project_id,
                        root_record(conn, &root, checkouts)?,
                        self.generation_from_connection(conn)?,
                    ))
                })
                .transpose()?)
        })?;
        let (project_id, record, generation) = registered
            .ok_or_else(|| domain("not_found", format!("{root} is not a registered root")))?;
        if record.identity == "bound" {
            return super::mutations::wire_value(json!({
                "projectId": project_id, "canonicalRoot": root,
                "oldIdentity": record.identity, "identity": record.identity,
                "registrationEpoch": record.registration_epoch,
                "approval": record.approval, "generation": generation, "noop": true,
            }));
        }
        if !matches!(record.identity, "replaced" | "unbound") {
            match disk_identity(&root) {
                // A missing Git marker does not look like a different checkout to reads.
                // Explicit repair may bind the plain folder with a new, unapproved epoch.
                DiskIdentity::Folder(_) => {}
                DiskIdentity::Unverifiable(failure) => return Err(failure.refusal(&root)),
                _ => {
                    return Err(domain(
                        "root_identity_unverifiable",
                        format!("{root}: identity is {}; retry", record.identity),
                    ))
                }
            }
        }
        // Reuse the binding journal operation so retirement and replay follow
        // exactly the same path as binding immediately after registration.
        let reply = self.bind_root_inner(&root, actor, true)?;
        let mut reply: serde_json::Value = serde_json::from_slice(&reply)
            .map_err(|error| domain("encode_failed", error.to_string()))?;
        let checkouts = Checkouts::of(&root);
        let current = self.read(|conn| root_record(conn, &root, &checkouts))?;
        reply["result"]["projectId"] = json!(project_id);
        reply["result"]["oldIdentity"] = json!(record.identity);
        reply["result"]["identity"] = json!(current.identity);
        reply["result"]["approval"] = json!(current.approval);
        serde_json::to_vec(&reply).map_err(|error| domain("encode_failed", error.to_string()))
    }

    /// Bind a registered root to the checkout on disk. A root already bound to
    /// the checkout that is there is left alone. A root whose checkout was
    /// replaced gets a new binding; the old epoch is retired as `replaced` and
    /// its approval goes with it.
    pub fn bind_root(&self, canonical_root: &str, actor: &str) -> Result<Vec<u8>, RegistryError> {
        self.bind_root_inner(canonical_root, actor, false)
    }

    fn bind_root_inner(
        &self,
        canonical_root: &str,
        actor: &str,
        explicit_rebind: bool,
    ) -> Result<Vec<u8>, RegistryError> {
        let binding = self.prepare_hub_binding(canonical_root)?;
        let actor = actor.to_string();
        self.mutation("bind_root", None, move |tx| {
            let project_id = tx
                .query_row(
                    "SELECT project_id FROM project_root WHERE canonical_root = ?1",
                    [&binding.root],
                    |row| row.get::<_, String>(0),
                )
                .optional()?
                .ok_or_else(|| {
                    domain(
                        "not_found",
                        format!("{} is not a registered root", binding.root),
                    )
                })?;
            if binding.folder.is_some() && !binding.still_present() {
                return Err(IdentityFailure::new(
                    IdentityReason::FolderPathChanged,
                    "the project folder changed while linking it; retry",
                )
                .refusal(&binding.root));
            }
            let written = binding.write_binding(
                tx,
                &project_id,
                &actor,
                self.principal,
                super::now_unix_millis(),
                explicit_rebind,
            )?;
            let current =
                active_binding(tx, &binding.root)?.expect("binding was applied or already present");
            let value = json!({"canonicalRoot": binding.root, "registrationEpoch": current.epoch});
            let (seq, payload) = written.map_or_else(
                || (None, value.clone()),
                |(seq, payload)| (Some(seq), payload),
            );
            Ok(Action {
                changed: seq.is_some(),
                seq,
                value,
                payload,
            })
        })
    }

    /// Bind every registered root that has no binding. A root whose identity
    /// cannot be read stays unbound and is reported; it answers `unverifiable`
    /// and authorizes nothing, which is where it should stay until fixed.
    pub fn bind_unbound_roots(&self, actor: &str) -> Result<Vec<BindReport>, RegistryError> {
        let roots = self.read(|conn| {
            let mut statement = conn.prepare(
                "SELECT pr.canonical_root FROM project_root pr
                 LEFT JOIN root_binding rb ON rb.canonical_root = pr.canonical_root
                 WHERE rb.canonical_root IS NULL ORDER BY pr.canonical_root",
            )?;
            let rows = statement
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>();
            rows
        })?;
        let mut report = Vec::with_capacity(roots.len());
        for root in roots {
            let outcome = match self.bind_root(&root, actor) {
                Ok(_) => "bound".to_string(),
                Err(RegistryError::Domain { code, .. }) => code,
                Err(error) => return Err(error),
            };
            report.push(BindReport { root, outcome });
        }
        Ok(report)
    }

    /// Approve a root's current binding. Refused unless the checkout on disk is
    /// the bound one, so an approval can never land on a replaced checkout.
    pub fn approve_root(
        &self,
        canonical_root: &str,
        actor: &str,
    ) -> Result<Vec<u8>, RegistryError> {
        let root_key = canonical_query_path(Path::new(canonical_root))?.0;
        self.upgrade_plain_root_to_git(&root_key, None)?;
        self.mutation("approve_root", None, |tx| {
            let mut checkouts = Checkouts::of(&root_key);
            checkouts.exact_folder_ids = self.is_foreign();
            let record = root_record(tx, &root_key, &checkouts)?;
            let Some(epoch) = record.registration_epoch.clone() else {
                if record.identity == "unverifiable" {
                    match checkouts.identity(&root_key) {
                        DiskIdentity::Unverifiable(failure) => {
                            return Err(failure.approval_refusal(&root_key))
                        }
                        DiskIdentity::Folder(_) => {
                            return Err(
                                IdentityFailure::git_became_plain().approval_refusal(&root_key)
                            )
                        }
                        _ => {}
                    }
                }
                return Err(domain(
                    if record.identity == "replaced" {
                        "root_replaced"
                    } else {
                        "root_not_bound"
                    },
                    format!("{root_key} is {}", record.identity),
                ));
            };
            let approved = approve_in(
                tx,
                &root_key,
                &epoch,
                actor,
                self.principal,
                super::now_unix_millis(),
            )?;
            let value = json!({"canonicalRoot": root_key, "registrationEpoch": epoch});
            Ok(match approved {
                Some((seq, payload)) => Action {
                    changed: true,
                    seq: Some(seq),
                    value,
                    payload,
                },
                None => Action {
                    changed: false,
                    seq: None,
                    value: value.clone(),
                    payload: value,
                },
            })
        })
    }

    /// Withdraw a root's approval, whatever is on disk at its path now.
    pub fn unapprove_root(
        &self,
        canonical_root: &str,
        actor: &str,
    ) -> Result<Vec<u8>, RegistryError> {
        let resolved = canonical_query_path(Path::new(canonical_root)).map(|(root, _)| root);
        let root = self.read(|conn| Ok(root_to_unapprove(conn, canonical_root, resolved)))??;
        self.withdraw_approval(&root, actor)
    }

    /// Withdraw the approval of the binding on record. The folder isn't read: an
    /// approval skipped because the folder is unmounted or replaced would apply
    /// again as soon as the bound checkout returned.
    fn withdraw_approval(&self, root: &str, actor: &str) -> Result<Vec<u8>, RegistryError> {
        self.mutation("unapprove_root", None, |tx| {
            let Some(binding) = active_binding(tx, root)? else {
                return Err(domain("root_not_bound", format!("{root} is unbound")));
            };
            let approved = approval_for(tx, &binding.epoch)?.journal_seq.is_some();
            let payload = json!(ApprovalPayload {
                canonical_root: root.to_owned(),
                registration_epoch: binding.epoch,
            });
            let seq = if approved {
                let seq = super::mutations::append(
                    tx,
                    "unapprove_root",
                    &payload,
                    actor,
                    None,
                    super::now_unix_millis(),
                    self.principal,
                )?;
                replay_binding_op(tx, seq, "unapprove_root", &payload)?;
                Some(seq)
            } else {
                None
            };
            Ok(Action {
                changed: approved,
                seq,
                value: payload.clone(),
                payload,
            })
        })
    }
}

fn is_registered_root(conn: &Connection, root: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM project_root WHERE canonical_root = ?1)",
        [root],
        |row| row.get(0),
    )
}

/// The registered root to unapprove: `resolved`, where the path leads now, or
/// the path as typed when `resolved` isn't a registered root or couldn't be
/// read. By the time an approval is withdrawn, the folder may be unreadable or
/// a link to somewhere else.
fn root_to_unapprove(
    conn: &Connection,
    typed: &str,
    resolved: Result<String, RegistryError>,
) -> Result<String, RegistryError> {
    if let Ok(root) = &resolved {
        if is_registered_root(conn, root)? {
            return resolved;
        }
    }
    let typed = super::lexical_path(Path::new(typed))
        .to_string_lossy()
        .into_owned();
    if is_registered_root(conn, &typed)? {
        return Ok(typed);
    }
    resolved
}

/// The nearest registered root at or above a path. Like resolving, it stops at
/// a separate checkout inside a project.
fn enclosing_root(
    conn: &Connection,
    path: &super::ResolvePath,
) -> rusqlite::Result<Option<String>> {
    for (folder, git) in path.ancestors() {
        let root = folder.to_string_lossy().into_owned();
        if is_registered_root(conn, &root)? {
            return Ok(Some(root));
        }
        if git.is_some() {
            break;
        }
    }
    Ok(None)
}

/// The project a path belongs to, and each of its roots with whether it has a
/// binding. Only `path` itself was read from disk, never the project's roots.
fn project_to_unapprove(
    conn: &Connection,
    raw_path: &str,
    path: Result<super::ResolvePath, RegistryError>,
) -> Result<(String, Vec<(String, bool)>), RegistryError> {
    let resolved = match path {
        Ok(path) => Ok(enclosing_root(conn, &path)?.unwrap_or(path.canonical_path)),
        Err(error) => Err(error),
    };
    let root = root_to_unapprove(conn, raw_path, resolved)?;
    let project_id = conn
        .query_row(
            "SELECT project_id FROM project_root WHERE canonical_root = ?1",
            [&root],
            |row| row.get::<_, String>(0),
        )
        .optional()?
        .ok_or_else(|| {
            domain(
                "not_found",
                format!("{raw_path} is not inside a registered root"),
            )
        })?;
    let mut statement = conn.prepare(
        "SELECT pr.canonical_root, rb.canonical_root IS NOT NULL FROM project_root pr
         LEFT JOIN root_binding rb ON rb.canonical_root = pr.canonical_root
         WHERE pr.project_id = ?1 ORDER BY pr.canonical_root",
    )?;
    let roots = statement
        .query_map([&project_id], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok((project_id, roots))
}

impl RegistryStore {
    /// Share project identity, but not root approval, with a checkout that
    /// shares a Git common directory with a current registered binding. The
    /// directory and token are read from disk for each request:
    /// rebinding a main checkout must immediately stop identifying old worktrees.
    pub(crate) fn reply_for_worktree(
        &self,
        conn: &Connection,
        path: &super::ResolvePath,
        checkouts: &Checkouts,
        gone: bool,
        generation: i64,
    ) -> rusqlite::Result<Option<ResolveReply>> {
        let Some(checkout) = path.nearest_checkout() else {
            return Ok(None);
        };
        let checkout = checkout.to_string_lossy();
        let Some(token) = checkouts.token(&checkout) else {
            return Ok(None);
        };
        let mut candidates = conn.prepare(
            "SELECT r.canonical_root, r.project_id
                 FROM root_binding AS b
                 JOIN project_root AS r ON r.canonical_root = b.canonical_root
                     AND r.project_id = b.project_id
                  WHERE b.incarnation = ?1 AND b.file_id IS NULL AND r.canonical_root <> ?2
                 ORDER BY r.canonical_root",
        )?;
        let mut rows = candidates.query(params![token, checkout])?;
        while let Some(row) = rows.next()? {
            let root: String = row.get(0)?;
            if checkouts.shares_common_directory(&checkout, &root, &token) {
                let project_id: String = row.get(1)?;
                let mut reply =
                    self.reply_for_project(conn, &project_id, "worktree", gone, generation)?;
                reply.canonical_root = Some(path.canonical_path.clone());
                reply.worktree_of = Some(root);
                return Ok(Some(reply));
            }
        }
        Ok(None)
    }

    /// Resolve with ancestor walking and root records. Used when root records
    /// are enabled; otherwise `resolve` omits the root-record fields.
    ///
    /// From the query upward, at each directory: a registered root answers
    /// (`root` at the query itself, `walk` above it); a `.git` file inside an
    /// attached container is a worker worktree (`containment`); any other
    /// directory with its own `.git` is a separate checkout, and the walk stops
    /// there rather than reaching past it into an enclosing project. A path in
    /// a container that is not inside a worktree answers `containment` with no
    /// records, which authorizes nothing.
    pub(crate) fn resolve_walk(
        &self,
        raw_path: &str,
        binding: Option<&ExecutionBinding>,
    ) -> Result<ResolveReply, RegistryError> {
        let (path, mut checkouts) = super::ResolvePath::read(raw_path, binding)?;
        self.read_with_checkouts(&mut checkouts, |conn, checkouts| {
            self.resolve_walk_in(conn, &path, binding, checkouts)
        })
    }

    pub(crate) fn resolve_walk_in(
        &self,
        conn: &Connection,
        path: &super::ResolvePath,
        binding: Option<&ExecutionBinding>,
        checkouts: &Checkouts,
    ) -> Result<ResolveReply, RegistryError> {
        let canonical_path = &path.canonical_path;
        let path_exists = path.path_exists;
        let query = || -> rusqlite::Result<ResolveReply> {
            let generation = self.generation_from_connection(conn)?;
            let with_fields = |mut reply: ResolveReply,
                               matched: Option<String>,
                               source: Option<String>,
                               records: Vec<RootRecord>| {
                let binding_status = match binding {
                    Some(binding) => Some(binding_status(conn, binding, checkouts)?),
                    None => None,
                };
                reply.canonical_root = Some(canonical_path.clone());
                reply.root_fields = Some(RootFields {
                    matched_root: matched,
                    source_root: source,
                    root_records: records,
                    binding_status,
                });
                Ok(reply)
            };
            let containers = containers(conn)?;
            let query = PathBuf::from(canonical_path);
            for (current, git) in path.ancestors() {
                let key = current.to_string_lossy().into_owned();
                if let Some(project_id) = conn
                    .query_row(
                        "SELECT project_id FROM project_root WHERE canonical_root = ?1",
                        [&key],
                        |row| row.get::<_, String>(0),
                    )
                    .optional()?
                {
                    let via = if current == query { "root" } else { "walk" };
                    let reply =
                        self.reply_for_project(conn, &project_id, via, !path_exists, generation)?;
                    let records = root_records(conn, &project_id, checkouts)?;
                    return with_fields(reply, Some(key), None, records);
                }
                if let Some(is_worktree_pointer) = git {
                    if let Some(container) = containers
                        .iter()
                        .filter(|container| {
                            is_worktree_pointer
                                && path_prefix_or_equal(Path::new(&container.parent), current)
                        })
                        .max_by_key(|container| container.parent.len())
                    {
                        let reply = self.reply_for_project(
                            conn,
                            &container.project_id,
                            "containment",
                            !path_exists,
                            generation,
                        )?;
                        let record = worktree_record(
                            conn,
                            &key,
                            container.source_root.as_deref(),
                            container.epoch.as_deref(),
                            checkouts,
                        )?;
                        return with_fields(
                            reply,
                            Some(key),
                            container.source_root.clone(),
                            vec![record],
                        );
                    }
                    break;
                }
            }
            if let Some(container) = containers
                .iter()
                .filter(|container| path_prefix_or_equal(Path::new(&container.parent), &query))
                .max_by_key(|container| container.parent.len())
            {
                let reply = self.reply_for_project(
                    conn,
                    &container.project_id,
                    "containment",
                    !path_exists,
                    generation,
                )?;
                return with_fields(reply, None, None, Vec::new());
            }
            if let Some(reply) =
                self.reply_for_worktree(conn, path, checkouts, !path_exists, generation)?
            {
                return Ok(reply);
            }
            let reply = ResolveReply {
                project_id: implicit_project_id(canonical_path),
                workspace_id: None,
                workspace_root: None,
                project_name: None,
                via: "implicit".to_string(),
                gone: !path_exists,
                generation,
                canonical_root: None,
                worktree_of: None,
                root_fields: None,
                unmanaged: None,
            };
            with_fields(reply, None, None, Vec::new())
        };
        query().map_err(Into::into)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct AddRootRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    pub project_id: String,
    pub root: String,
    #[serde(default)]
    pub actor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct RemoveRootRequest {
    pub project_id: String,
    pub root: String,
    #[serde(default)]
    pub actor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct MoveRootToNewProjectRequest {
    pub from_project_id: String,
    pub root: String,
    pub name: String,
    #[serde(default)]
    pub actor: Option<String>,
}

/// Attach a worker container to a root's current approved binding, before any
/// worktree is created in it. It can never add or replace a root.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct AttachDerivedParentRequest {
    pub project_id: String,
    pub root: String,
    pub incarnation: String,
    pub registration_epoch: String,
    pub container: String,
    #[serde(default)]
    pub actor: Option<String>,
}

/// The registered root that contains `path` or that `path` contains, other
/// than `path` itself. Roots never nest, so every folder resolves to at most
/// one registered root.
fn nested_root(conn: &Connection, path: &str) -> rusqlite::Result<Option<(String, String)>> {
    let mut statement = conn.prepare("SELECT canonical_root, project_id FROM project_root")?;
    let rows = statement
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows.into_iter().find(|(root, _)| {
        root != path
            && (path_prefix_or_equal(Path::new(root), Path::new(path))
                || path_prefix_or_equal(Path::new(path), Path::new(root)))
    }))
}

/// Refuses a root that overlaps another project's root or a worker container
/// directory, nested either way. Adding and attaching a root both apply it.
pub(crate) fn check_root_location(conn: &Connection, root: &str) -> Result<(), RegistryError> {
    if let Some((nested, owner)) = nested_root(conn, root)? {
        return Err(domain(
            "root_nested",
            format!("{root} overlaps {nested}, a root of {owner}"),
        ));
    }
    if let Some(container) = containers(conn)?.into_iter().find(|c| {
        path_prefix_or_equal(Path::new(&c.parent), Path::new(root))
            || path_prefix_or_equal(Path::new(root), Path::new(&c.parent))
    }) {
        return Err(domain(
            "root_overlaps_container",
            format!("{root} overlaps worker container {}", container.parent),
        ));
    }
    Ok(())
}

/// A root gets a fresh registration epoch, never an inherited approval.
pub(crate) fn fresh_binding(
    root: &str,
    project: &str,
    ids: &IdSource,
) -> Result<Option<Value>, RegistryError> {
    let binding = match prepare_binding(root, ids) {
        Ok(binding) => binding,
        // Label attachments inside a checkout may still register, but they
        // cannot bind independently of the checkout's top-level folder.
        Err(RegistryError::Domain {
            detail: Some(detail),
            ..
        }) if detail["reason"] == "not_repository_root" => return Ok(None),
        Err(error) => return Err(error),
    };
    Ok(Some(
        serde_json::to_value(binding.payload(project, None))
            .map_err(|error| domain("encode_failed", error.to_string()))?,
    ))
}

/// Another project that already owns one of these GitHub repositories through
/// one of its roots. Only effective owned remotes participate, so a fork's
/// upstream does not claim the upstream project's repository.
pub(crate) fn repository_owner(
    conn: &Connection,
    project_id: &str,
    remotes: &[GitRemote],
) -> rusqlite::Result<Option<(String, String)>> {
    if remotes.is_empty() {
        return Ok(None);
    }
    let mut statement =
        conn.prepare("SELECT canonical_root, project_id FROM project_root WHERE project_id <> ?1")?;
    let rows = statement
        .query_map([project_id], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (root, owner) in rows {
        for theirs in super::ownership::root_remotes(conn, &root)?
            .0
            .into_iter()
            .filter(|r| r.owned)
        {
            if let Some(mine) = remotes.iter().find(|mine| {
                mine.owned
                    && mine.owner.eq_ignore_ascii_case(&theirs.owner)
                    && mine.repo.eq_ignore_ascii_case(&theirs.repo)
            }) {
                return Ok(Some((format!("{}/{}", mine.owner, mine.repo), owner)));
            }
        }
    }
    Ok(None)
}

fn apply_add_root(
    tx: &Transaction<'_>,
    request: &AddRootRequest,
    now: i64,
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO project_root (canonical_root, project_id, added_at) VALUES (?1, ?2, ?3)",
        params![request.root, request.project_id, now],
    )?;
    tx.execute(
        "INSERT OR IGNORE INTO project_alias (old_id, project_id, created_at) VALUES (?1, ?2, ?3)",
        params![implicit_project_id(&request.root), request.project_id, now],
    )?;
    Ok(())
}

/// Removing a root retires its binding (and approval) and revokes every worker
/// container attached under it, in the same journal entry.
pub(crate) fn apply_remove_root(
    tx: &Transaction<'_>,
    request: &RemoveRootRequest,
    seq: i64,
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO retired_binding (registration_epoch, canonical_root, project_id, incarnation, reason, retired_seq)
         SELECT registration_epoch, canonical_root, project_id, incarnation, 'removed', ?2
         FROM root_binding WHERE canonical_root = ?1",
        params![request.root, seq],
    )?;
    tx.execute(
        "DELETE FROM root_approval WHERE registration_epoch IN
         (SELECT registration_epoch FROM root_binding WHERE canonical_root = ?1)",
        [&request.root],
    )?;
    tx.execute(
        "DELETE FROM root_binding WHERE canonical_root = ?1",
        [&request.root],
    )?;
    tx.execute(
        "DELETE FROM derived_root_parent WHERE source_root = ?1",
        [&request.root],
    )?;
    tx.execute(
        "DELETE FROM project_alias WHERE old_id = ?1 AND project_id = ?2",
        params![implicit_project_id(&request.root), request.project_id],
    )?;
    tx.execute(
        "DELETE FROM project_root_replaced WHERE canonical_root = ?1",
        [&request.root],
    )?;
    tx.execute(
        "DELETE FROM project_root WHERE canonical_root = ?1",
        [&request.root],
    )?;
    Ok(())
}

fn apply_attach(
    tx: &Transaction<'_>,
    request: &AttachDerivedParentRequest,
) -> rusqlite::Result<()> {
    // Attaching a container again after its root was rebound replaces the row
    // from the retired binding. Any other existing row makes the insert fail.
    tx.execute(
        "DELETE FROM derived_root_parent
         WHERE canonical_parent = ?1 AND project_id = ?2 AND source_root = ?3",
        params![request.container, request.project_id, request.root],
    )?;
    tx.execute(
        "INSERT INTO derived_root_parent (canonical_parent, project_id, source_root, registration_epoch)
         VALUES (?1, ?2, ?3, ?4)",
        params![request.container, request.project_id, request.root, request.registration_epoch],
    )?;
    Ok(())
}

/// Replay the root-membership ops. Returns false for ops this module does not
/// own.
pub(crate) fn replay_root_op(
    tx: &Transaction<'_>,
    seq: i64,
    op: &str,
    value: &Value,
    now: i64,
) -> rusqlite::Result<bool> {
    let decode =
        |error: serde_json::Error| rusqlite::Error::ToSqlConversionFailure(Box::new(error));
    match op {
        "add_root" => apply_add_root(
            tx,
            &serde_json::from_value(value.clone()).map_err(decode)?,
            now,
        )?,
        "remove_root" => apply_remove_root(
            tx,
            &serde_json::from_value(value.clone()).map_err(decode)?,
            seq,
        )?,
        "attach_derived_parent" => {
            apply_attach(tx, &serde_json::from_value(value.clone()).map_err(decode)?)?
        }
        _ => return Ok(false),
    }
    Ok(true)
}

impl RegistryStore {
    pub fn add_root(&self, request: AddRootRequest) -> Result<Vec<u8>, RegistryError> {
        self.with_principal("entorhinal").add_root(request)
    }

    pub fn remove_root(&self, request: RemoveRootRequest) -> Result<Vec<u8>, RegistryError> {
        self.with_principal("entorhinal").remove_root(request)
    }

    pub fn move_root_to_new_project(
        &self,
        request: MoveRootToNewProjectRequest,
    ) -> Result<Vec<u8>, RegistryError> {
        self.with_principal("entorhinal")
            .move_root_to_new_project(request)
    }

    pub fn attach_derived_parent(
        &self,
        request: AttachDerivedParentRequest,
    ) -> Result<Vec<u8>, RegistryError> {
        self.with_principal("entorhinal")
            .attach_derived_parent(request)
    }

    pub fn set_project_approval(
        &self,
        raw_path: &str,
        actor: &str,
        approve: bool,
    ) -> Result<Vec<u8>, RegistryError> {
        self.with_principal("entorhinal")
            .set_project_approval(raw_path, actor, approve)
    }
}

impl super::JournalWriter<'_> {
    pub fn move_root_to_new_project(
        &self,
        request: MoveRootToNewProjectRequest,
    ) -> Result<Vec<u8>, RegistryError> {
        self.move_root_to_new_project_at(request, super::now_unix_millis())
    }

    /// Transfer a checkout and its recorded identity together, so no shared
    /// writer can claim the key between removal and registration.
    pub fn move_root_to_new_project_at(
        &self,
        mut request: MoveRootToNewProjectRequest,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        request.root = canonical_query_path(Path::new(&request.root))?.0;
        let actor = request.actor.clone().unwrap_or_else(|| "module".into());
        self.mutation("move_root_to_new_project", None, |tx| {
            let owner = tx.query_row(
                "SELECT project_id FROM project_root WHERE canonical_root=?1",
                [&request.root], |r| r.get::<_, String>(0),
            ).optional()?;
            match owner {
                Some(owner) if owner == request.from_project_id => {}
                Some(owner) => return Err(root_conflict(&owner, format!("{} is a root of {owner}", request.root))),
                None => return Err(domain("not_found", format!("{} is not a registered root", request.root))),
            }
            let count: i64 = tx.query_row(
                "SELECT COUNT(*) FROM project_root WHERE project_id=?1",
                [&request.from_project_id], |r| r.get(0),
            )?;
            if count <= 1 {
                return Err(domain("last_root", format!("{} is the only root of {}; rename the project instead", request.root, request.from_project_id)));
            }
            let root_key = crate::root_keys::mapped_key(tx, &request.root)?;
            if let Some(key) = &root_key {
                if let Some(other) = tx.query_row(
                    "SELECT canonical_root FROM project_root WHERE project_id=?1 AND root_key_kind=?2 AND root_key=?3 AND canonical_root<>?4 ORDER BY canonical_root LIMIT 1",
                    [&request.from_project_id, &key.kind, &key.root_key, &request.root], |r| r.get::<_, String>(0),
                ).optional()? {
                    return Err(domain("root_key_in_use", format!("{} is also carried by {other}", key.root_key)));
                }
            }
            let registration = crate::RegisterRequest {
                name: request.name.clone(),
                roots: vec![request.root.clone()],
                actor: request.actor.clone(),
                ..Default::default()
            };
            let project_id = super::mutations::mint("register1", &registration.name, &registration.roots);
            if tx.query_row("SELECT 1 FROM project WHERE project_id=?1 UNION ALL SELECT 1 FROM project_alias WHERE old_id=?1", [&project_id], |r| r.get::<_, i64>(0)).optional()?.is_some() {
                return Err(domain("project_id_occupied", &project_id));
            }
            let remove = RemoveRootRequest {
                project_id: request.from_project_id.clone(),
                root: request.root.clone(),
                actor: request.actor.clone(),
            };
            let payload = serde_json::to_value(&remove).map_err(|e| domain("encode_failed", e.to_string()))?;
            let seq = super::mutations::append(tx, "remove_root", &payload, &actor, None, now, self.principal)?;
            apply_remove_root(tx, &remove, seq)?;
            if let Some(key) = &root_key {
                let release = crate::root_keys::ReleaseRootKey {
                    project_id: request.from_project_id.clone(),
                    kind: key.kind.clone(),
                    root_key: key.root_key.clone(),
                };
                let value = serde_json::to_value(&release).map_err(|e| domain("encode_failed", e.to_string()))?;
                super::mutations::append(tx, "root_key.release", &value, &actor, None, now, self.principal)?;
                crate::root_keys::release(tx, &release)?;
            }
            let keys = std::collections::BTreeMap::from([(request.root.clone(), root_key.clone())]);
            let registered = self.register_in(tx, &registration, now, Some(&keys))?;
            Ok(Action {
                changed: true,
                seq: registered.seq,
                value: json!({"fromProjectId":request.from_project_id,"projectId":project_id,"name":request.name,"root":request.root,"rootKey":root_key}),
                payload: registered.payload,
            })
        })
    }

    /// Add a root to an existing project. Refused when the root belongs to
    /// another project, nests inside or around any registered root, sits in or
    /// around a worker container, or names a GitHub repository another project
    /// already owns. The new root is unbound and unapproved.
    pub fn add_root(&self, request: AddRootRequest) -> Result<Vec<u8>, RegistryError> {
        self.add_root_at(request, super::now_unix_millis())
    }

    /// Reuse the logical write's timestamp when a moved log head requires retry.
    pub fn add_root_at(
        &self,
        mut request: AddRootRequest,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        request.root = super::mutations::canonical(&request.root)?;
        self.mutation("add_root", None, |tx| self.add_root_in(tx, &request, now))
    }

    pub(crate) fn add_root_in(
        &self,
        tx: &Transaction<'_>,
        request: &AddRootRequest,
        now: i64,
    ) -> Result<Action, RegistryError> {
        let actor = request.actor.clone().unwrap_or_else(|| "module".into());
        let project = &request.project_id;
        if tx
            .query_row(
                "SELECT 1 FROM project WHERE project_id = ?1",
                [project],
                |row| row.get::<_, i64>(0),
            )
            .optional()?
            .is_none()
        {
            return Err(domain("not_found", project.clone()));
        }
        crate::rootless::require_folders(tx, project)?;
        if let Some(owner) = tx
            .query_row(
                "SELECT project_id FROM project_root WHERE canonical_root = ?1",
                [&request.root],
                |row| row.get::<_, String>(0),
            )
            .optional()?
        {
            if &owner == project {
                crate::unmanaged::supersede(tx, project, std::slice::from_ref(&request.root))?;
                let value = json!({"projectId": project, "root": request.root});
                return Ok(Action {
                    changed: false,
                    seq: None,
                    value: value.clone(),
                    payload: value,
                });
            }
            return Err(root_conflict(
                &owner,
                format!("{} is a root of {owner}", request.root),
            ));
        }
        check_root_location(tx, &request.root)?;
        let root_key =
            crate::root_keys::incoming(tx, project, &request.root, request.label.as_deref())?;
        let (remotes, _) = super::ownership::root_remotes(tx, &request.root)?;
        if let Some((repository, owner)) = repository_owner(tx, project, &remotes)? {
            return Err(domain(
                "repository_owned",
                format!("{repository} belongs to {owner}"),
            ));
        }
        let payload = serde_json::to_value(request)
            .map_err(|error| domain("encode_failed", error.to_string()))?;
        let seq =
            super::mutations::append(tx, "add_root", &payload, &actor, None, now, self.principal)?;
        apply_add_root(tx, request, now)?;
        crate::unmanaged::supersede(tx, project, std::slice::from_ref(&request.root))?;
        let mut mappings = Vec::new();
        crate::root_keys::assign(tx, project, &request.root, root_key, now, &mut mappings)?;
        crate::root_keys::journal_assignments(tx, mappings, &actor, now, self.principal)?;
        Ok(Action {
            changed: true,
            seq: Some(seq),
            value: json!({"projectId": project, "root": request.root}),
            payload,
        })
    }

    /// Remove one local root. With shared identity enabled, the project and its
    /// keys may still be in use on other machines, even after its last local root.
    pub fn remove_root(&self, mut request: RemoveRootRequest) -> Result<Vec<u8>, RegistryError> {
        request.root = canonical_query_path(Path::new(&request.root))?.0;
        self.mutation("remove_root", None, |tx| {
            self.remove_root_in(tx, &request, super::now_unix_millis())
        })
    }

    pub(crate) fn remove_root_in(
        &self,
        tx: &Transaction<'_>,
        request: &RemoveRootRequest,
        now: i64,
    ) -> Result<Action, RegistryError> {
        let actor = request.actor.clone().unwrap_or_else(|| "module".into());
        let owner = tx
            .query_row(
                "SELECT project_id FROM project_root WHERE canonical_root = ?1",
                [&request.root],
                |row| row.get::<_, String>(0),
            )
            .optional()?;
        match owner {
            Some(owner) if owner == request.project_id => {}
            Some(owner) => {
                return Err(root_conflict(
                    &owner,
                    format!("{} is a root of {owner}", request.root),
                ))
            }
            None => {
                return Err(domain(
                    "not_found",
                    format!("{} is not a registered root", request.root),
                ))
            }
        }
        let count: i64 = tx.query_row(
            "SELECT COUNT(*) FROM project_root WHERE project_id = ?1",
            [&request.project_id],
            |row| row.get(0),
        )?;
        if count <= 1 && !super::log_schema::log_enabled(tx)? {
            return Err(domain(
                "last_root",
                format!(
                    "{} is the only root of {}; remove the project instead",
                    request.root, request.project_id
                ),
            ));
        }
        let payload = serde_json::to_value(request)
            .map_err(|error| domain("encode_failed", error.to_string()))?;
        let seq = super::mutations::append(
            tx,
            "remove_root",
            &payload,
            &actor,
            None,
            now,
            self.principal,
        )?;
        apply_remove_root(tx, request, seq)?;
        Ok(Action {
            changed: true,
            seq: Some(seq),
            value: json!({"projectId": request.project_id, "root": request.root}),
            payload,
        })
    }

    /// Attach a worker container to a root's current binding. The caller names
    /// the binding it verified; the container is recorded only if that is
    /// still the root's active, approved binding and the checkout on disk is
    /// still it. An identical attachment is a no-op. One made under an earlier
    /// binding of the same root, since retired, is replaced.
    pub fn attach_derived_parent(
        &self,
        mut request: AttachDerivedParentRequest,
    ) -> Result<Vec<u8>, RegistryError> {
        request.container = super::mutations::canonical(&request.container)?;
        let actor = request.actor.clone().unwrap_or_else(|| "module".into());
        self.upgrade_plain_root_to_git(&request.root, None)?;
        self.mutation("attach_derived_parent", None, move |tx| {
            let value = json!({"projectId": request.project_id, "root": request.root, "container": request.container, "registrationEpoch": request.registration_epoch});
            let mut checkouts = Checkouts::of(&request.root);
            checkouts.exact_folder_ids = self.is_foreign();
            let record = root_record(tx, &request.root, &checkouts)?;
            let owner = tx
                .query_row("SELECT project_id FROM project_root WHERE canonical_root = ?1", [&request.root], |row| row.get::<_, String>(0))
                .optional()?;
            // Each refusal names what failed, in the order a caller would fix
            // it. Every one of them means "nothing was attached".
            match owner.as_deref() {
                Some(owner) if owner == request.project_id => {}
                Some(owner) => return Err(root_conflict(owner, format!("{} is a root of {owner}, not {}", request.root, request.project_id))),
                None => return Err(domain("root_not_registered", format!("{} is not a registered root", request.root))),
            }
            let is_retired = |epoch: &str| {
                tx.query_row("SELECT EXISTS(SELECT 1 FROM retired_binding WHERE registration_epoch = ?1)", [epoch], |row| row.get::<_, bool>(0))
            };
            if is_retired(&request.registration_epoch)? {
                return Err(domain("binding_retired", format!("epoch {} of {} has been retired", request.registration_epoch, request.root)));
            }
            if record.identity == "replaced" {
                return Err(domain("root_replaced", format!("the checkout at {} is not the one that was bound", request.root)));
            }
            if record.registration_epoch.as_deref() != Some(request.registration_epoch.as_str()) {
                return Err(domain("binding_stale", format!("{} is not bound under epoch {}", request.root, request.registration_epoch)));
            }
            if record.incarnation.as_ref().map(|i| i.value.as_str()) != Some(request.incarnation.as_str()) {
                return Err(domain("incarnation_mismatch", format!("the incarnation given for {} is not the bound checkout's", request.root)));
            }
            if record.approval.state != "approved" {
                return Err(domain("binding_unapproved", format!("{} is not approved", request.root)));
            }
            let existing = containers(tx)?;
            if let Some(same) = existing.iter().find(|c| c.parent == request.container) {
                let same_root = same.project_id == request.project_id
                    && same.source_root.as_deref() == Some(request.root.as_str());
                if same_root && same.epoch.as_deref() == Some(request.registration_epoch.as_str()) {
                    return Ok(Action { changed: false, seq: None, value: value.clone(), payload: value });
                }
                // Rebinding a root keeps the containers attached under its old
                // epoch, so that worktrees in them read as retired.
                let replaceable = match &same.epoch {
                    Some(epoch) if same_root => is_retired(epoch)?,
                    _ => false,
                };
                if !replaceable {
                    return Err(domain("container_foreign", format!("{} is attached to another binding", request.container)));
                }
            }
            if let Some(other) = existing.iter().find(|c| {
                c.parent != request.container
                    && (path_prefix_or_equal(Path::new(&c.parent), Path::new(&request.container))
                        || path_prefix_or_equal(Path::new(&request.container), Path::new(&c.parent)))
            }) {
                return Err(domain("container_overlaps", format!("{} overlaps container {}", request.container, other.parent)));
            }
            let mut roots = tx.prepare("SELECT canonical_root FROM project_root")?;
            let roots = roots.query_map([], |row| row.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            if let Some(root) = roots.iter().find(|root| {
                path_prefix_or_equal(Path::new(root.as_str()), Path::new(&request.container))
                    || path_prefix_or_equal(Path::new(&request.container), Path::new(root.as_str()))
            }) {
                return Err(domain("container_overlaps", format!("{} overlaps registered root {root}", request.container)));
            }
            let payload = serde_json::to_value(&request).map_err(|error| domain("encode_failed", error.to_string()))?;
            let seq = super::mutations::append(tx, "attach_derived_parent", &payload, &actor, None, super::now_unix_millis(), self.principal)?;
            apply_attach(tx, &request)?;
            Ok(Action { changed: true, seq: Some(seq), value, payload })
        })
    }

    /// Approve (or withdraw) every root of the project a path belongs to. The
    /// operator approves a project, seeing all of its roots, so approval is
    /// refused unless every root's checkout is identified: approving a project
    /// with a root nobody can identify would approve whatever lands there.
    /// Withdrawing covers every root, including one that can't be read now.
    pub fn set_project_approval(
        &self,
        raw_path: &str,
        actor: &str,
        approve: bool,
    ) -> Result<Vec<u8>, RegistryError> {
        if !approve {
            return self.unapprove_project(raw_path, actor);
        }
        let reply = self.resolve_walk(raw_path, None)?;
        let fields = reply.root_fields.clone().unwrap_or(RootFields {
            matched_root: None,
            source_root: None,
            root_records: Vec::new(),
            binding_status: None,
        });
        if !matches!(reply.via.as_str(), "root" | "walk") || fields.root_records.is_empty() {
            return Err(domain(
                "not_found",
                format!("{raw_path} is not inside a registered root"),
            ));
        }
        if let Some(record) = fields.root_records.iter().find(|r| r.identity != "bound") {
            if record.identity == "unverifiable" {
                match disk_identity(&record.root) {
                    DiskIdentity::Unverifiable(failure) => {
                        return Err(failure.approval_refusal(&record.root))
                    }
                    DiskIdentity::Folder(_)
                        if self
                            .read(|conn| active_binding(conn, &record.root))?
                            .is_some_and(|bound| bound.folder.is_none()) =>
                    {
                        return Err(
                            IdentityFailure::git_became_plain().approval_refusal(&record.root)
                        );
                    }
                    _ => {}
                }
            }
            return Err(domain(
                "root_not_bound",
                format!(
                    "{} is {}; nothing is approved",
                    record.root, record.identity
                ),
            ));
        }
        let mut roots = Vec::new();
        for record in &fields.root_records {
            let outcome: Value = serde_json::from_slice(&self.approve_root(&record.root, actor)?)
                .map_err(|error| domain("encode_failed", error.to_string()))?;
            roots.push(json!({
                "root": record.root,
                "registrationEpoch": outcome["result"]["registrationEpoch"],
                "noop": outcome["result"]["noop"],
            }));
        }
        super::mutations::wire_value(json!({"projectId": reply.project_id, "roots": roots}))
    }

    /// Withdraw the approval of every bound root of the project a path belongs
    /// to, including one that is away or replaced now. A root that was never
    /// bound has no approval to withdraw and no registration epoch, which every
    /// entry of the reply must carry, so the reply leaves it out.
    fn unapprove_project(&self, raw_path: &str, actor: &str) -> Result<Vec<u8>, RegistryError> {
        let path = read_root(raw_path, super::ResolvePath::read_path)
            .unwrap_or_else(|failure| Err(failure.refusal(raw_path)));
        let (project_id, roots) =
            self.read(|conn| Ok(project_to_unapprove(conn, raw_path, path)))??;
        let mut replies = Vec::with_capacity(roots.len());
        for (root, bound) in roots {
            if !bound {
                continue;
            }
            let outcome: Value = serde_json::from_slice(&self.withdraw_approval(&root, actor)?)
                .map_err(|error| domain("encode_failed", error.to_string()))?;
            replies.push(json!({
                "root": root,
                "registrationEpoch": outcome["result"]["registrationEpoch"],
                "noop": outcome["result"]["noop"],
            }));
        }
        super::mutations::wire_value(json!({"projectId": project_id, "roots": replies}))
    }
}

impl RegistryStore {
    /// Resolve without changing approval, for `ck projects trust`.
    pub fn trust(&self, raw_path: &str) -> Result<ResolveReply, RegistryError> {
        self.resolve_walk(raw_path, None)
    }
}

struct Container {
    parent: String,
    project_id: String,
    source_root: Option<String>,
    epoch: Option<String>,
}

fn containers(conn: &Connection) -> rusqlite::Result<Vec<Container>> {
    let mut statement = conn.prepare(
        "SELECT canonical_parent, project_id, source_root, registration_epoch FROM derived_root_parent",
    )?;
    let rows = statement
        .query_map([], |row| {
            Ok(Container {
                parent: row.get(0)?,
                project_id: row.get(1)?,
                source_root: row.get(2)?,
                epoch: row.get(3)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>();
    rows
}

pub(crate) fn matched_managed_path(
    conn: &Connection,
    resolved: &ResolveReply,
    path: &str,
) -> rusqlite::Result<String> {
    if let Some(root) = resolved.worktree_of.as_ref().or_else(|| {
        resolved
            .root_fields
            .as_ref()
            .and_then(|fields| fields.matched_root.as_ref())
    }) {
        return Ok(root.clone());
    }
    // Plain containment has no root record, but can still identify a project
    // through a registered worktree container.
    containers(conn)?
        .into_iter()
        .filter(|container| {
            container.project_id == resolved.project_id
                && path_prefix_or_equal(Path::new(&container.parent), Path::new(path))
        })
        .max_by_key(|container| container.parent.len())
        .map(|container| container.source_root.unwrap_or(container.parent))
        .ok_or(rusqlite::Error::QueryReturnedNoRows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mutations::tests::{register, result, Fixture};
    use crate::{RegisterRequest, RemoveRequest};

    /// A checkout with a `.git` directory and, optionally, a GitHub remote.
    fn repo(fixture: &Fixture, name: &str, remote: Option<&str>) -> String {
        let root = fixture.dir(name);
        let git = Path::new(&root).join(".git");
        fs::create_dir_all(&git).unwrap();
        let mut config = String::from("[core]\n\tbare = false\n");
        if let Some(url) = remote {
            config.push_str(&format!("[remote \"origin\"]\n\turl = {url}\n\tfetch = +refs/heads/*:refs/remotes/origin/*\n"));
        }
        fs::write(git.join("config"), config).unwrap();
        root
    }

    /// A linked worktree of `source` at `path`, laid out the way git does it.
    fn worktree(source: &str, path: &str, name: &str) {
        let admin = Path::new(source).join(".git/worktrees").join(name);
        fs::create_dir_all(&admin).unwrap();
        fs::write(admin.join("commondir"), "../..\n").unwrap();
        fs::create_dir_all(path).unwrap();
        fs::write(
            Path::new(path).join(".git"),
            format!("gitdir: {}\n", admin.display()),
        )
        .unwrap();
    }

    fn store(label: &str) -> Fixture {
        let mut fixture = Fixture::new(label);
        fixture.store.use_sequential_ids();
        fixture
    }

    #[test]
    fn fresh_store_resolve_includes_root_records() {
        let fixture = Fixture::new("fresh-resolve-root-records");
        let root = repo(&fixture, "checkout", None);
        register(&fixture, "pj-fresh", root.clone());

        let reply = fixture.store.resolve(&root).unwrap();
        let fields = reply.root_fields.expect("resolve must include root fields");
        assert_eq!(fields.root_records.len(), 1);
        assert_eq!(fields.root_records[0].root, root);
        assert_eq!(fields.root_records[0].identity, "unbound");
    }

    pub(super) fn child_path(base: &str, components: &[&str]) -> String {
        components
            .iter()
            .fold(PathBuf::from(base), |path, component| path.join(component))
            .to_str()
            .unwrap()
            .to_owned()
    }

    pub(super) fn child_dir(base: &str, components: &[&str]) -> String {
        let path = child_path(base, components);
        fs::create_dir_all(&path).unwrap();
        RegistryStore::canonical_mutation_root(&path).unwrap()
    }

    #[test]
    fn git_common_dir_uses_registry_canonical_paths_for_both_layouts() {
        let f = store("git-common-paths");
        let root = repo(&f, "checkout", None);
        let admin = Path::new(&root).join(".git");
        let expected = RegistryStore::canonical_mutation_root(admin.to_str().unwrap()).unwrap();
        assert_eq!(
            git_common_dir(Path::new(&root)).unwrap(),
            PathBuf::from(expected)
        );
        let common = f.dir("common");
        fs::write(admin.join("commondir"), &common).unwrap();
        assert_eq!(
            git_common_dir(Path::new(&root)).unwrap(),
            PathBuf::from(common)
        );
    }

    #[test]
    fn plain_project_folder_refresh_preserves_approval_and_replays() {
        let f = store("plain-refresh");
        let root = f.dir("plain");
        register(&f, "pj-plain", root.clone());
        let stored = FolderIdentity {
            file_id: "unix:1:42".into(),
            volume_uuid: Some("volume".into()),
        };
        let current = FolderIdentity {
            file_id: "unix:2:42".into(),
            volume_uuid: stored.volume_uuid.clone(),
        };
        let prepared = PreparedBinding {
            root: root.clone(),
            incarnation: "opaque-incarnation".into(),
            epoch: "epoch".into(),
            folder: Some(stored),
        };
        let approval = f
            .store
            .db
            .with_conn_fenced(|tx| {
                let payload = prepared.payload("pj-plain", None);
                let seq = crate::mutations::append(
                    tx,
                    "bind_root",
                    &json!(payload),
                    "test",
                    None,
                    1,
                    "direct",
                )?;
                apply_bind(tx, &payload, seq)?;
                let approve = json!(ApprovalPayload {
                    canonical_root: root.clone(),
                    registration_epoch: prepared.epoch.clone()
                });
                let seq = crate::mutations::append(
                    tx,
                    "approve_root",
                    &approve,
                    "test",
                    None,
                    2,
                    "direct",
                )?;
                replay_binding_op(tx, seq, "approve_root", &approve)?;
                let bound = active_binding(tx, &root)?.unwrap();
                for disk in [
                    DiskIdentity::Folder(current.clone()),
                    DiskIdentity::NoToken(Some(current.clone())),
                    DiskIdentity::Token(bound.incarnation.clone(), Some(current.clone())),
                ] {
                    assert!(bound.matches_disk(&disk, false));
                    assert!(
                        !bound.matches_disk(&disk, true),
                        "foreign reads require the exact file ID"
                    );
                }
                Ok(seq)
            })
            .unwrap();
        let refresh = |observe: &FolderIdentity| {
            let rows = f.store.read(identity_candidates).unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].root, root);
            f.store
                .db
                .with_conn_fenced(|tx| rows[0].apply(tx, observe.clone(), 3))
                .unwrap()
        };
        refresh(&FolderIdentity {
            file_id: "unix:2:43".into(),
            ..current.clone()
        });
        assert_eq!(f.store.generation().unwrap(), approval);
        let stale = f.store.read(identity_candidates).unwrap();
        refresh(&current);
        refresh(&current);
        f.store
            .db
            .with_conn_fenced(|tx| stale[0].apply(tx, current.clone(), 4))
            .unwrap();
        assert_eq!(f.store.generation().unwrap(), approval + 1);
        assert!(f
            .store
            .journal_tail(approval, 10)
            .unwrap()
            .entries
            .is_empty());
        assert!(f.store.rebuild().unwrap().replay.ok);
        f.store
            .read(|conn| {
                let bound = active_binding(conn, &root)?.unwrap();
                assert_eq!(bound.folder, Some(current));
                assert_eq!(bound.incarnation, prepared.incarnation);
                assert_eq!(bound.epoch, prepared.epoch);
                assert_eq!(
                    approval_for(conn, &bound.epoch)?.journal_seq,
                    Some(approval)
                );
                Ok(())
            })
            .unwrap();
        assert!(f.store.verify().unwrap().ok);
    }

    fn fields(reply: &ResolveReply) -> &RootFields {
        reply.root_fields.as_ref().expect("root fields present")
    }

    fn first_record(fixture: &Fixture, path: &str) -> RootRecord {
        fields(&fixture.store.resolve(path).unwrap()).root_records[0].clone()
    }

    fn git(root: &str, args: &[&str]) {
        let output = std::process::Command::new("git")
            .arg("-C")
            .arg(root)
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    fn bind_plain(f: &Fixture, project: &str, root: &str, approved: bool) -> BindingRow {
        register(f, project, root.to_owned());
        bind(f, root);
        if approved {
            f.store.approve_root(root, "test").unwrap();
        }
        let bound = f
            .store
            .read(|conn| active_binding(conn, root))
            .unwrap()
            .unwrap();
        assert!(bound.folder.is_some());
        bound
    }

    fn scan_upgrades(f: &Fixture) {
        f.store
            .upgrade_plain_roots_to_git(Instant::now() + Duration::from_secs(30))
            .unwrap();
    }

    fn binding_cell_state(f: &Fixture, root: &str) -> (BindingRow, i64, Approval) {
        f.store
            .read(|conn| {
                let bound = active_binding(conn, root)?.unwrap();
                let seq = conn.query_row(
                    "SELECT bound_seq FROM root_binding WHERE canonical_root=?1",
                    [root],
                    |row| row.get(0),
                )?;
                let approval = approval_for(conn, &bound.epoch)?;
                Ok((bound, seq, approval))
            })
            .unwrap()
    }

    #[test]
    fn plain_binding_git_init_keeps_approval_and_upgrades_for_worktrees() {
        let f = Fixture::new("plain-git-upgrade");
        let root = f.dir("plain");
        let bound = bind_plain(&f, "pj-plain", &root, true);
        let (_, bound_seq, approval) = binding_cell_state(&f, &root);
        let before = f.store.generation().unwrap();
        let execution = ExecutionBinding {
            root: root.clone(),
            incarnation: bound.incarnation.clone(),
            registration_epoch: bound.epoch.clone(),
        };
        git(&root, &["init", "-q"]);
        let token = Path::new(&root).join(".git").join(INCARNATION_FILE);
        let reply = f
            .store
            .resolve_with_binding(&root, Some(&execution))
            .unwrap();
        assert_eq!(fields(&reply).binding_status, Some("active"));
        let listing = f.store.enumerate(None).unwrap();
        for record in [
            &fields(&reply).root_records[0],
            &listing.projects[0].root_records.as_ref().unwrap()[0],
        ] {
            assert_eq!(record.identity, "bound");
            assert_eq!(record.approval, approval);
            assert_eq!(record.registration_epoch.as_ref(), Some(&bound.epoch));
            assert!(record.needs_git_upgrade);
        }
        assert!(!token.exists());
        assert_eq!(f.store.generation().unwrap(), before);

        let container = f.dir("container");
        f.store
            .attach_derived_parent(AttachDerivedParentRequest {
                container: container.clone(),
                project_id: "pj-plain".into(),
                root: root.clone(),
                incarnation: bound.incarnation.clone(),
                registration_epoch: bound.epoch.clone(),
                actor: None,
            })
            .unwrap();
        assert_eq!(
            fs::read_to_string(&token).unwrap().trim(),
            bound.incarnation
        );
        let git_binding = BindingRow {
            folder: None,
            ..bound
        };
        assert_eq!(
            binding_cell_state(&f, &root),
            (git_binding.clone(), bound_seq, approval.clone())
        );
        assert_eq!(f.store.generation().unwrap(), before + 2);
        let tail = f.store.journal_tail(before, 10).unwrap();
        assert_eq!(tail.entries.len(), 1);
        assert_eq!(tail.entries[0].op, "attach_derived_parent");

        let revision = || {
            f.store
                .read(|conn| {
                    let revision = crate::root_revision::Snapshot::read(conn)?
                        .registration(conn, "pj-plain", &root)?;
                    assert!(!revision.unchanged_since(conn, before, "pj-plain", &root)?);
                    Ok(revision)
                })
                .unwrap()
        };
        let upgraded_revision = revision();
        let (_, prior_hash) = crate::root_revision::Revision::parse(
            listing.projects[0].root_records.as_ref().unwrap()[0]
                .registration_revision
                .as_deref()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(upgraded_revision.hash, prior_hash);
        assert!(f.store.verify().unwrap().ok);
        assert!(f.store.rebuild().unwrap().replay.ok);
        assert_eq!(revision(), upgraded_revision);
        assert_eq!(
            binding_cell_state(&f, &root),
            (git_binding, bound_seq, approval)
        );
        git(
            &root,
            &[
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.com",
                "commit",
                "-qm",
                "Initial",
                "--allow-empty",
            ],
        );
        let outside = child_path(&root, &["..", "external-worktree"]);
        let inside = child_path(&container, &["worker"]);
        git(&root, &["worktree", "add", "--quiet", "--detach", &outside]);
        git(&root, &["worktree", "add", "--quiet", "--detach", &inside]);
        let reply = f.store.resolve(&outside).unwrap();
        assert_eq!(reply.via, "worktree");
        assert_eq!(reply.project_id, "pj-plain");
        assert!(reply.root_fields.is_none());
        let reply = f.store.resolve(&inside).unwrap();
        assert_eq!(reply.via, "containment");
        let record = &fields(&reply).root_records[0];
        assert_eq!(record.identity, "bound");
        assert_eq!(record.approval.state, "approved");
    }

    #[test]
    fn unapproved_plain_binding_can_be_approved_after_git_init() {
        let f = Fixture::new("plain-git-unapproved");
        let root = f.dir("plain");
        let bound = bind_plain(&f, "pj-plain", &root, false);
        git(&root, &["init", "-q"]);
        let record = first_record(&f, &root);
        assert_eq!(record.identity, "bound");
        assert_eq!(record.approval.state, "unapproved");
        f.store.approve_root(&root, "test").unwrap();
        let (after, _, approval) = binding_cell_state(&f, &root);
        assert_eq!(
            after,
            BindingRow {
                folder: None,
                ..bound
            }
        );
        assert_eq!(approval.state, "approved");
    }

    #[test]
    fn plain_binding_upgrade_never_grants_approval() {
        let f = Fixture::new("plain-git-upgrade-unapproved");
        let root = f.dir("plain");
        let bound = bind_plain(&f, "pj-plain", &root, false);
        git(&root, &["init", "-q"]);
        scan_upgrades(&f);
        let (after, _, approval) = binding_cell_state(&f, &root);
        assert_eq!(
            after,
            BindingRow {
                folder: None,
                ..bound
            }
        );
        assert_eq!(approval.state, "unapproved");
        assert_eq!(approval.journal_seq, None);
    }

    #[test]
    fn plain_binding_replacement_and_foreign_tokens_are_not_upgraded() {
        let f = Fixture::new("plain-git-replaced");
        let root = f.dir("plain");
        let bound = bind_plain(&f, "pj-plain", &root, true);
        let other = repo(&f, "other", None);
        register(&f, "pj-other", other.clone());
        bind(&f, &other);
        git(&root, &["init", "-q"]);
        let token = Path::new(&root).join(".git").join(INCARNATION_FILE);
        let other_token = fs::read(Path::new(&other).join(".git").join(INCARNATION_FILE)).unwrap();
        fs::write(&token, &other_token).unwrap();
        let before = f.store.generation().unwrap();
        let check_replaced = || {
            let record = first_record(&f, &root);
            assert_eq!(record.identity, "replaced");
            assert_eq!(record.approval.state, "unapproved");
            assert!(!record.needs_git_upgrade);
            scan_upgrades(&f);
            assert_eq!(f.store.generation().unwrap(), before);
            assert_eq!(binding_cell_state(&f, &root).0, bound);
        };
        check_replaced();
        assert_eq!(fs::read(&token).unwrap(), other_token);

        // Keep the old folder alive so a new folder cannot reuse its file ID.
        fs::rename(&root, f.root.join("original")).unwrap();
        fs::create_dir(&root).unwrap();
        git(&root, &["init", "-q"]);
        check_replaced();
        assert!(!token.exists());
        fs::write(&token, format!("{}\n", bound.incarnation)).unwrap();
        check_replaced();
    }

    #[test]
    fn plain_binding_symlink_to_git_is_not_upgraded() {
        let f = Fixture::new("plain-git-symlink");
        let root = f.dir("plain");
        bind_plain(&f, "pj-plain", &root, true);
        let moved = f.root.join("original");
        fs::rename(&root, &moved).unwrap();
        git(moved.to_str().unwrap(), &["init", "-q"]);
        if !crate::mutations::path_identity_tests::symlink_dir(
            &moved,
            Path::new(&root),
            "plain_binding_symlink_to_git_is_not_upgraded",
        ) {
            return;
        }
        let listing = f.store.enumerate(None).unwrap();
        let record = &listing.projects[0].root_records.as_ref().unwrap()[0];
        assert_eq!(record.identity, "replaced");
        assert_eq!(record.approval.state, "unapproved");
        let before = f.store.generation().unwrap();
        scan_upgrades(&f);
        assert_eq!(f.store.generation().unwrap(), before);
        assert!(!moved.join(".git").join(INCARNATION_FILE).exists());
    }

    #[test]
    fn git_binding_cannot_be_replaced_by_git_init() {
        let f = Fixture::new("git-reinit");
        let root = f.dir("checkout");
        git(&root, &["init", "-q"]);
        register(&f, "pj-git", root.clone());
        bind(&f, &root);
        f.store.approve_root(&root, "test").unwrap();
        let before = f.store.generation().unwrap();
        fs::remove_dir_all(Path::new(&root).join(".git")).unwrap();
        git(&root, &["init", "-q"]);
        let record = first_record(&f, &root);
        assert_eq!(record.identity, "replaced");
        assert_eq!(record.approval.state, "unapproved");
        scan_upgrades(&f);
        assert_eq!(f.store.generation().unwrap(), before);
        assert!(!Path::new(&root)
            .join(".git")
            .join(INCARNATION_FILE)
            .exists());
    }

    #[test]
    fn foreign_plain_binding_reads_git_init_but_does_not_upgrade() {
        let f = Fixture::new("plain-git-foreign");
        let root = f.dir("plain");
        f.store.check_store_origin(Some("local"), 1).unwrap();
        let bound = bind_plain(&f, "pj-plain", &root, true);
        f.store.check_store_origin(Some("other"), 2).unwrap();
        assert!(f.store.is_foreign());
        git(&root, &["init", "-q"]);
        let record = first_record(&f, &root);
        assert_eq!(record.identity, "bound");
        assert_eq!(record.approval.state, "approved");
        assert!(!record.needs_git_upgrade);
        let before = f.store.generation().unwrap();
        scan_upgrades(&f);
        assert_eq!(f.store.generation().unwrap(), before);
        assert_eq!(binding_cell_state(&f, &root).0, bound);
        assert!(!Path::new(&root)
            .join(".git")
            .join(INCARNATION_FILE)
            .exists());
    }

    #[test]
    fn plain_binding_git_upgrade_resumes_with_its_own_token() {
        let f = Fixture::new("plain-git-resume");
        let root = f.dir("plain");
        let bound = bind_plain(&f, "pj-plain", &root, true);
        git(&root, &["init", "-q"]);
        let common = Path::new(&root).join(".git");
        create_token(&common, &bound.incarnation).unwrap();
        let before = f.store.generation().unwrap();
        let record = first_record(&f, &root);
        assert_eq!(record.approval.state, "approved");
        assert!(record.needs_git_upgrade);
        scan_upgrades(&f);
        scan_upgrades(&f);
        assert_eq!(f.store.generation().unwrap(), before + 1);
        let (after, _, approval) = binding_cell_state(&f, &root);
        assert_eq!(
            after,
            BindingRow {
                folder: None,
                ..bound
            }
        );
        assert_eq!(approval, record.approval);
        let op = f
            .store
            .read(|conn| {
                conn.query_row(
                    "SELECT op FROM registry_journal WHERE seq=?1",
                    [before + 1],
                    |row| row.get::<_, String>(0),
                )
            })
            .unwrap();
        assert_eq!(op, UPGRADE_PLAIN_TO_GIT);
    }

    fn bind(fixture: &Fixture, root: &str) -> String {
        let value = result(&fixture.store.bind_root(root, "test").unwrap());
        value["registrationEpoch"].as_str().unwrap().to_string()
    }

    fn check_resolve(fixture: &Fixture, path: &str, check: impl Fn(ResolveReply)) {
        check(fixture.store.resolve_with_binding(path, None).unwrap());
    }

    fn assert_implicit(reply: ResolveReply, path: &str) {
        assert_eq!(reply.via, "implicit");
        assert_eq!(reply.project_id, implicit_project_id(path));
        assert_eq!(reply.canonical_root.as_deref(), Some(path));
        assert!(reply.worktree_of.is_none());
        assert!(serde_json::to_value(reply)
            .unwrap()
            .get("worktreeOf")
            .is_none());
    }

    #[test]
    fn registry_review_copied_checkout_is_not_a_linked_worktree() {
        let f = store("copied-checkout");
        let source = repo(&f, "source", None);
        register(&f, "pj-source", source.clone());
        bind(&f, &source);
        let copy = repo(&f, "copy", None);
        fs::copy(
            Path::new(&source).join(".git").join(INCARNATION_FILE),
            Path::new(&copy).join(".git").join(INCARNATION_FILE),
        )
        .unwrap();

        check_resolve(&f, &copy, |reply| assert_implicit(reply, &copy));
    }

    #[test]
    fn external_worktree_resolves_current_project_without_root_approval() {
        let f = store("external-worktree");
        let root = repo(&f, "main", None);
        register(&f, "pj-main", root.clone());
        let epoch = bind(&f, &root);
        f.store.approve_root(&root, "test").unwrap();
        let workspace_root = f.dir("workspace");
        f.store
            .assign_workspace(crate::AssignWorkspaceRequest {
                project_id: "pj-main".into(),
                workspace_id: "ws-main".into(),
                workspace_name: Some("Workspace".into()),
                ..Default::default()
            })
            .unwrap();
        f.store
            .set_workspace_root(crate::SetWorkspaceRootRequest {
                workspace_id: "ws-main".into(),
                root: Some(workspace_root.clone()),
                ..Default::default()
            })
            .unwrap();
        let worker = f.dir("workers/task");
        worktree(&root, &worker, "task");
        let deep = child_dir(&worker, &["src", "nested"]);
        let missing = child_path(&deep, &["not-yet-created"]);
        let captured = ExecutionBinding {
            root: root.clone(),
            incarnation: token_of(&root),
            registration_epoch: epoch,
        };
        for path in [&worker, &deep, &missing] {
            check_resolve(&f, path, |reply| {
                assert_eq!(reply.project_id, "pj-main");
                assert_eq!(reply.project_name.as_deref(), Some("pj-main"));
                assert_eq!(reply.via, "worktree");
                assert_eq!(reply.canonical_root.as_deref(), Some(path.as_str()));
                assert_eq!(reply.worktree_of.as_deref(), Some(root.as_str()));
                assert_eq!(reply.workspace_id.as_deref(), Some("ws-main"));
                assert_eq!(
                    reply.workspace_root.as_deref(),
                    Some(workspace_root.as_str())
                );
                assert_eq!(reply.gone, path == &missing);
                assert!(reply.root_fields.is_none());
                let json = serde_json::to_value(reply).unwrap();
                assert_eq!(json["worktreeOf"], root);
                for field in ["matchedRoot", "sourceRoot", "rootRecords", "bindingStatus"] {
                    assert!(
                        json.get(field).is_none(),
                        "worktrees must not inherit {field}"
                    );
                }
            });
            let reply = f.store.resolve_with_binding(path, Some(&captured)).unwrap();
            assert_eq!(reply.via, "worktree");
            assert!(reply.root_fields.is_none());
        }
    }

    #[test]
    fn resolve_reads_the_disk_before_its_snapshot_never_inside_it() {
        let f = store("disk-before-snapshot");
        let root = repo(&f, "main", None);
        register(&f, "pj-main", root.clone());
        bind(&f, &root);
        let missing = child_path(&root, &["created-during-snapshot"]);
        let token_file = Path::new(&root).join(".git").join(INCARNATION_FILE);
        let token = fs::read(&token_file).unwrap();
        {
            // While the snapshot is held, create the queried folder and take
            // the checkout's token away. Neither may change the reply: both
            // were read before the snapshot began.
            let armed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
            let (folder, file) = (missing.clone(), token_file.clone());
            f.store.set_read_hook(Some(std::sync::Arc::new(move || {
                if armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
                    fs::create_dir_all(&folder).unwrap();
                    fs::remove_file(&file).unwrap();
                }
            })));
            let reply = f.store.resolve(&missing).unwrap();
            f.store.set_read_hook(None);
            assert!(reply.gone, "existence was read before the snapshot");
            assert_eq!(
                (reply.project_id.as_str(), reply.via.as_str()),
                ("pj-main", "walk")
            );
            assert_eq!(fields(&reply).root_records[0].identity, "bound");
            fs::remove_dir(&missing).unwrap();
            fs::write(&token_file, &token).unwrap();
        }
    }

    #[test]
    fn external_worktree_with_unbound_main_stays_implicit() {
        let f = store("external-unbound");
        let root = f.dir("main");
        register(&f, "pj-main", root.clone());
        repo(&f, "main", None);
        let worker = f.dir("worker");
        worktree(&root, &worker, "task");
        check_resolve(&f, &worker, |reply| assert_implicit(reply, &worker));
    }

    #[test]
    fn external_worktree_with_unmatched_token_stays_implicit() {
        let f = store("external-unmatched");
        let root = repo(&f, "main", None);
        register(&f, "pj-main", root.clone());
        bind(&f, &root);
        let other = repo(&f, "unregistered", None);
        fs::write(
            Path::new(&other).join(".git").join(INCARNATION_FILE),
            format!("{}\n", "f".repeat(64)),
        )
        .unwrap();
        assert!(matches!(disk_identity(&other), DiskIdentity::Token(..)));
        assert_ne!(token_of(&root), "f".repeat(64));
        let worker = f.dir("worker");
        worktree(&other, &worker, "task");
        check_resolve(&f, &worker, |reply| assert_implicit(reply, &worker));
    }

    #[test]
    fn external_worktree_with_retired_token_stays_implicit_after_rebind() {
        let f = store("external-retired");
        let root = repo(&f, "main", None);
        register(&f, "pj-main", root.clone());
        let old_epoch = bind(&f, &root);
        let worker = f.dir("worker");
        worktree(&root, &worker, "task");
        check_resolve(&f, &worker, |reply| assert_eq!(reply.via, "worktree"));
        // Preserve the old repository and its token, as when a checkout is replaced.
        let old_git = Path::new(&root).with_file_name("old-git");
        fs::rename(Path::new(&root).join(".git"), &old_git).unwrap();
        fs::write(
            Path::new(&worker).join(".git"),
            format!("gitdir: {}\n", old_git.join("worktrees/task").display()),
        )
        .unwrap();
        repo(&f, "main", None);
        let new_epoch = bind(&f, &root);
        assert_ne!(new_epoch, old_epoch);
        check_resolve(&f, &worker, |reply| assert_implicit(reply, &worker));
    }

    #[test]
    fn external_worktree_with_unverifiable_metadata_stays_implicit() {
        let f = store("external-unverifiable");
        let root = repo(&f, "main", None);
        register(&f, "pj-main", root.clone());
        bind(&f, &root);
        let worker = f.dir("worker");
        worktree(&root, &worker, "task");
        let commondir = Path::new(&root).join(".git/worktrees/task/commondir");
        fs::remove_file(&commondir).unwrap();
        // A directory cannot be read as a commondir file, even by a privileged test runner.
        fs::create_dir(&commondir).unwrap();
        check_resolve(&f, &worker, |reply| assert_implicit(reply, &worker));
        fs::remove_dir(&commondir).unwrap();
        fs::write(&commondir, "../missing-common\n").unwrap();
        check_resolve(&f, &worker, |reply| assert_implicit(reply, &worker));
        fs::write(&commondir, "../..\n").unwrap();
        fs::write(
            Path::new(&root).join(".git").join(INCARNATION_FILE),
            "invalid-token\n",
        )
        .unwrap();
        check_resolve(&f, &worker, |reply| assert_implicit(reply, &worker));
    }

    #[test]
    fn external_worktree_fallback_preserves_registered_and_unrelated_paths() {
        let f = store("external-unchanged");
        let root = repo(&f, "main", None);
        f.store
            .register(RegisterRequest {
                project_id: Some("pj-main".into()),
                name: "pj-main".into(),
                roots: vec![root.clone()],
                derived_root_parents: vec![root.clone()],
                ..Default::default()
            })
            .unwrap();
        bind(&f, &root);
        let deep = child_dir(&root, &["src", "nested"]);
        let admin = RegistryStore::canonical_mutation_root(&child_path(&root, &[".git"])).unwrap();
        for path in [&root, &deep, &admin] {
            check_resolve(&f, path, |reply| {
                assert_eq!(reply.project_id, "pj-main");
                assert_eq!(reply.via, if path == &root { "root" } else { "walk" });
                assert!(reply.worktree_of.is_none());
                assert!(serde_json::to_value(reply)
                    .unwrap()
                    .get("worktreeOf")
                    .is_none());
            });
        }
        let unrelated = f.dir("unrelated");
        check_resolve(&f, &unrelated, |reply| assert_implicit(reply, &unrelated));
        let worker = f.dir("worker");
        worktree(&root, &worker, "task");
        let nested = repo(&f, "worker/nested", None);
        let query = child_dir(&nested, &["src"]);
        check_resolve(&f, &query, |reply| assert_implicit(reply, &query));
    }

    #[test]
    fn external_worktree_fallback_accepts_shared_separate_git_directory() {
        let f = store("external-separate");
        let root = repo(&f, "main", None);
        let common = Path::new(&root).with_file_name("common");
        fs::rename(Path::new(&root).join(".git"), &common).unwrap();
        fs::write(
            Path::new(&root).join(".git"),
            format!("gitdir: {}\n", common.display()),
        )
        .unwrap();
        register(&f, "pj-main", root.clone());
        bind(&f, &root);
        let checkout = f.dir("separate-checkout");
        fs::write(
            Path::new(&checkout).join(".git"),
            format!("gitdir: {}\n", common.display()),
        )
        .unwrap();
        check_resolve(&f, &checkout, |reply| {
            assert_eq!(reply.project_id, "pj-main");
            assert_eq!(reply.via, "worktree");
            assert_eq!(reply.worktree_of.as_deref(), Some(root.as_str()));
        });
    }

    fn remove(fixture: &Fixture, id: &str) {
        fixture
            .store
            .remove(RemoveRequest {
                project_id: Some(id.into()),
                ..Default::default()
            })
            .unwrap();
    }

    #[test]
    fn symlinked_git_directory_reads_remotes_and_binds() {
        let f = store("git-symlink");
        let root = repo(&f, "alpha", Some("https://github.com/owner/symlink.git"));
        let common = Path::new(&root).with_file_name("common");
        fs::rename(Path::new(&root).join(".git"), &common).unwrap();
        if !crate::mutations::path_identity_tests::symlink_dir(
            &common,
            &Path::new(&root).join(".git"),
            "symlinked_git_directory_reads_remotes_and_binds",
        ) {
            return;
        }
        assert_eq!(git_common_dir(Path::new(&root)).unwrap(), common);
        assert_eq!(github_remotes(Path::new(&root)).unwrap()[0].repo, "symlink");
        register(&f, "pj-P", root.clone());
        bind(&f, &root);
        assert!(common.join(INCARNATION_FILE).is_file());
        assert_eq!(first_record(&f, &root).identity, "bound");
    }

    #[test]
    fn separate_git_directory_without_commondir_reads_remotes_and_binds() {
        let f = store("git-separate");
        let root = f.dir("alpha");
        let common = Path::new(&root).with_file_name("common");
        let output = std::process::Command::new("git")
            .args(["init", "--quiet", "--separate-git-dir"])
            .arg(&common)
            .arg(&root)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        fs::write(
            common.join("config"),
            "[remote \"origin\"]\nurl = https://github.com/owner/separate.git\n",
        )
        .unwrap();
        assert!(!common.join("commondir").exists());
        assert_eq!(git_common_dir(Path::new(&root)).unwrap(), common);
        assert_eq!(
            github_remotes(Path::new(&root)).unwrap()[0].repo,
            "separate"
        );
        register(&f, "pj-P", root.clone());
        bind(&f, &root);
        assert!(common.join(INCARNATION_FILE).is_file());
        assert_eq!(first_record(&f, &root).identity, "bound");

        let linked = f.dir("linked");
        fs::write(
            Path::new(&linked).join(".git"),
            format!("gitdir: {}\n", common.display()),
        )
        .unwrap();
        let resolved = f.store.resolve(&linked).unwrap();
        assert_eq!(resolved.via, "worktree");
        assert_eq!(resolved.worktree_of.as_deref(), Some(root.as_str()));
    }

    #[test]
    fn worktree_commondir_is_followed_and_missing_admin_stays_an_error() {
        let f = store("git-worktree");
        let source = repo(&f, "source", Some("https://github.com/owner/common.git"));
        let root = f.dir("worktree");
        worktree(&source, &root, "linked");
        assert_eq!(
            git_common_dir(Path::new(&root)).unwrap(),
            Path::new(&source).join(".git")
        );
        assert_eq!(github_remotes(Path::new(&root)).unwrap()[0].repo, "common");
        fs::remove_dir_all(Path::new(&source).join(".git/worktrees/linked")).unwrap();
        assert!(git_common_dir(Path::new(&root)).is_err());
        assert!(github_remotes(Path::new(&root)).unwrap().is_empty());
        fs::remove_file(Path::new(&root).join(".git")).unwrap();
        assert!(git_common_dir(Path::new(&root)).is_err());
    }

    #[test]
    fn marker_accepts_one_lf_or_crlf_and_rejects_other_endings() {
        let f = store("marker-newlines");
        let root = repo(&f, "alpha", None);
        register(&f, "pj-P", root.clone());
        let common = Path::new(&root).join(".git");
        let token = "a".repeat(64);
        for ending in ["\n", "\r\n"] {
            fs::write(common.join(INCARNATION_FILE), format!("{token}{ending}")).unwrap();
            bind(&f, &root);
            assert_eq!(first_record(&f, &root).identity, "bound", "{ending:?}");
        }
        for ending in ["", "\r", "\n\n", "\r\n\n", "\r\r\n"] {
            fs::write(common.join(INCARNATION_FILE), format!("{token}{ending}")).unwrap();
            assert!(
                matches!(read_token(&common), DiskIdentity::Unverifiable(_)),
                "{ending:?}"
            );
        }
    }

    #[test]
    fn config_comments_other_sections_includes_and_rewrites_are_skipped() {
        let f = store("config-sections");
        let root = repo(&f, "alpha", None);
        let common = Path::new(&root).join(".git");
        fs::write(
            common.join("config"),
            concat!(
                "# comment\n[includeIf \"gitdir:somewhere/\"]\npath = extra.config\n",
                "[url \"https://github.com/\"]\ninsteadOf = gh:\n",
                "[remote \"origin\"]\n; url = https://github.com/wrong/comment.git\n",
                "url = https://github.com/owner/direct.git\n",
                "[core]\nurl = https://github.com/wrong/core.git\n",
                "[remote \"alias\"]\nurl = gh:owner/alias.git\n",
            ),
        )
        .unwrap();
        fs::write(
            common.join("extra.config"),
            "[remote \"included\"]\nurl = https://github.com/wrong/included.git\n",
        )
        .unwrap();
        let remotes = github_remotes(Path::new(&root)).unwrap();
        assert_eq!(remotes.len(), 1);
        assert_eq!(remotes[0].repo, "direct");
        fs::write(common.join("config"), [0xff]).unwrap();
        assert_eq!(
            github_remotes(Path::new(&root)).unwrap_err(),
            fs::read_to_string(common.join("config"))
                .unwrap_err()
                .to_string()
        );
        fs::write(common.join("config"), "[core]\nbare = false\n").unwrap();
        assert!(github_remotes(Path::new(&root)).unwrap().is_empty());
    }

    #[test]
    fn binding_writes_a_token_and_identity_comes_only_from_it() {
        let f = store("token");
        let root = repo(&f, "alpha", None);
        register(&f, "pj-alpha", root.clone());
        bind(&f, &root);
        let token =
            fs::read_to_string(Path::new(&root).join(".git").join(INCARNATION_FILE)).unwrap();
        assert_eq!(token.len(), 65);
        assert!(token.ends_with('\n') && is_token(token.trim_end()));
        let record = first_record(&f, &root);
        assert_eq!(record.identity, "bound");
        assert_eq!(record.incarnation.as_ref().unwrap().value, token.trim_end());
        // Same path, same metadata, different token: another checkout.
        fs::write(
            Path::new(&root).join(".git").join(INCARNATION_FILE),
            format!("{}\n", "f".repeat(64)),
        )
        .unwrap();
        let record = first_record(&f, &root);
        assert_eq!(record.identity, "replaced");
        assert!(record.registration_epoch.is_none());
    }

    #[test]
    fn an_interrupted_token_write_leaves_the_checkout_bindable() {
        let f = store("token-interrupted");
        let root = repo(&f, "alpha", None);
        register(&f, "pj-alpha", root.clone());
        let common = Path::new(&root).join(".git");
        let token_files = || {
            fs::read_dir(&common)
                .unwrap()
                .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                .filter(|name| name.starts_with(INCARNATION_FILE))
                .collect::<Vec<_>>()
        };
        create_token_with(&common, &"a".repeat(64), |file| {
            file.write_all(b"aaaa")?;
            // Stopping here, as a crash would, must not leave a partial token.
            assert!(!common.join(INCARNATION_FILE).exists());
            Err(std::io::Error::other("no space left"))
        })
        .unwrap_err();
        assert!(token_files().is_empty());

        bind(&f, &root);
        assert_eq!(first_record(&f, &root).identity, "bound");
        assert_eq!(token_files(), [INCARNATION_FILE]);
        let token = token_of(&root);
        assert_eq!(create_token(&common, &"b".repeat(64)).unwrap(), token);
        assert_eq!(token_of(&root), token);
        assert_eq!(token_files(), [INCARNATION_FILE]);
    }

    #[test]
    fn a_token_is_placed_without_hard_links_but_never_over_an_existing_one() {
        let f = store("token-rename");
        let common = PathBuf::from(f.dir("common"));
        let staged = common.join("staged");
        let path = common.join("placed");
        // Folders can't be hard-linked, so staging one stands in for a drive
        // that has no hard links at all.
        fs::create_dir(&staged).unwrap();
        place_token(&staged, &path).unwrap();
        assert!(path.exists() && !staged.exists());
        fs::create_dir(&staged).unwrap();
        assert_eq!(
            place_token(&staged, &path).unwrap_err().kind(),
            ErrorKind::AlreadyExists
        );
        assert!(staged.exists());
    }

    #[test]
    fn a_reclone_at_the_same_path_loses_approval_and_rebinding_retires_the_old_epoch() {
        let f = store("reclone");
        let root = repo(&f, "alpha", None);
        register(&f, "pj-alpha", root.clone());
        let old_epoch = bind(&f, &root);
        f.store.approve_root(&root, "test").unwrap();
        let token =
            fs::read_to_string(Path::new(&root).join(".git").join(INCARNATION_FILE)).unwrap();
        let captured = ExecutionBinding {
            root: root.clone(),
            incarnation: token.trim_end().to_string(),
            registration_epoch: old_epoch.clone(),
        };
        fs::remove_dir_all(Path::new(&root).join(".git")).unwrap();
        repo(&f, "alpha", None);
        let reply = f
            .store
            .resolve_with_binding(&root, Some(&captured))
            .unwrap();
        assert_eq!(fields(&reply).binding_status, Some("replaced"));
        assert_eq!(fields(&reply).root_records[0].approval.state, "unapproved");
        let err = f.store.approve_root(&root, "test").unwrap_err();
        assert!(err.to_string().starts_with("root_replaced"), "{err}");

        let new_epoch = bind(&f, &root);
        assert_ne!(new_epoch, old_epoch);
        let reply = f
            .store
            .resolve_with_binding(&root, Some(&captured))
            .unwrap();
        assert_eq!(fields(&reply).binding_status, Some("replaced"));
        let record = &fields(&reply).root_records[0];
        assert_eq!(
            (record.identity, record.approval.state),
            ("bound", "unapproved")
        );
    }

    #[test]
    fn remove_readd_unchanged_checkout_rotates_registration_epoch() {
        let f = store("readd");
        let root = repo(&f, "alpha", None);
        register(&f, "pj-alpha", root.clone());
        let first = bind(&f, &root);
        f.store.approve_root(&root, "test").unwrap();
        let token =
            fs::read_to_string(Path::new(&root).join(".git").join(INCARNATION_FILE)).unwrap();
        let captured = ExecutionBinding {
            root: root.clone(),
            incarnation: token.trim_end().to_string(),
            registration_epoch: first.clone(),
        };
        remove(&f, "pj-alpha");
        register(&f, "pj-alpha-2", root.clone());
        let second = bind(&f, &root);
        let token_after =
            fs::read_to_string(Path::new(&root).join(".git").join(INCARNATION_FILE)).unwrap();
        assert_eq!(token, token_after, "an unchanged checkout keeps its token");
        assert_ne!(
            first, second,
            "a new registration lifetime gets a new epoch"
        );
        let reply = f
            .store
            .resolve_with_binding(&root, Some(&captured))
            .unwrap();
        assert_eq!(fields(&reply).binding_status, Some("retired"));
        assert_eq!(fields(&reply).root_records[0].approval.state, "unapproved");
    }

    #[test]
    fn trust_walk_checks_matched_root_epoch_approval() {
        let f = store("walk");
        let root = repo(&f, "alpha", None);
        register(&f, "pj-alpha", root.clone());
        let epoch = bind(&f, &root);
        let sub = child_dir(&root, &["src", "deep"]);
        fs::create_dir_all(&sub).unwrap();
        let reply = f.store.resolve(&sub).unwrap();
        assert_eq!(reply.via, "walk");
        assert_eq!(reply.project_id, "pj-alpha");
        assert_eq!(fields(&reply).matched_root.as_deref(), Some(root.as_str()));
        let record = &fields(&reply).root_records[0];
        assert_eq!(record.registration_epoch.as_deref(), Some(epoch.as_str()));
        assert_eq!(record.approval.state, "unapproved");
        f.store.approve_root(&root, "test").unwrap();
        let record = first_record(&f, &sub);
        assert_eq!(record.approval.state, "approved");
    }

    #[test]
    fn the_walk_stops_at_a_separate_checkout_inside_a_project() {
        let f = store("nested");
        let root = repo(&f, "alpha", None);
        register(&f, "pj-alpha", root.clone());
        let vendored = child_dir(&root, &["vendor", "other"]);
        fs::create_dir_all(Path::new(&vendored).join(".git")).unwrap();
        let reply = f.store.resolve(&child_path(&vendored, &["src"])).unwrap();
        assert_eq!(reply.via, "implicit");
        assert!(fields(&reply).root_records.is_empty());
    }

    #[test]
    fn missing_worktree_admin_dir_does_not_inherit_new_clone_identity() {
        let f = store("admin");
        let root = repo(&f, "alpha", None);
        register(&f, "pj-alpha", root.clone());
        let epoch = bind(&f, &root);
        f.store.approve_root(&root, "test").unwrap();
        let container = f.dir("worktrees");
        attach(&f, &container, "pj-alpha", &root, &epoch);
        let wt = child_path(&container, &["task-1"]);
        worktree(&root, &wt, "task-1");
        assert_eq!(first_record(&f, &wt).identity, "bound");
        // The admin directory goes (a reclone of the source), and the worktree's
        // pointer now names a place a new clone might fill: not proof.
        fs::remove_dir_all(Path::new(&root).join(".git/worktrees/task-1")).unwrap();
        let record = first_record(&f, &wt);
        assert_eq!(record.identity, "unverifiable");
        assert_eq!(record.approval.state, "unapproved");
    }

    #[test]
    fn a_worktree_attached_under_a_retired_epoch_carries_no_binding() {
        let f = store("wt-retired");
        let root = repo(&f, "alpha", None);
        register(&f, "pj-alpha", root.clone());
        let epoch = bind(&f, &root);
        f.store.approve_root(&root, "test").unwrap();
        let container = f.dir("worktrees");
        attach(&f, &container, "pj-alpha", &root, &epoch);
        let wt = child_path(&container, &["task-1"]);
        worktree(&root, &wt, "task-1");
        let record = first_record(&f, &wt);
        assert_eq!(
            (record.identity, record.approval.state),
            ("bound", "approved")
        );
        // Rebinding the source under a new epoch (a replaced checkout) retires
        // what the container was attached under.
        fs::write(
            Path::new(&root).join(".git").join(INCARNATION_FILE),
            format!("{}\n", "e".repeat(64)),
        )
        .unwrap();
        bind(&f, &root);
        let record = first_record(&f, &wt);
        assert_eq!(
            (record.identity, record.approval.state),
            ("retired", "unapproved")
        );
    }

    #[test]
    fn a_container_can_be_attached_again_after_its_root_is_rebound() {
        let f = store("wt-reattach");
        let root = repo(&f, "alpha", None);
        let other = repo(&f, "beta", None);
        register(&f, "pj-alpha", root.clone());
        register(&f, "pj-beta", other.clone());
        let epoch = bind(&f, &root);
        let other_epoch = bind(&f, &other);
        f.store.approve_root(&root, "test").unwrap();
        f.store.approve_root(&other, "test").unwrap();
        let container = f.dir("worktrees");
        attach(&f, &container, "pj-alpha", &root, &epoch);
        let wt = child_path(&container, &["task-1"]);
        worktree(&root, &wt, "task-1");

        fs::write(
            Path::new(&root).join(".git").join(INCARNATION_FILE),
            format!("{}\n", "e".repeat(64)),
        )
        .unwrap();
        let epoch = bind(&f, &root);
        f.store.approve_root(&root, "test").unwrap();
        assert_eq!(first_record(&f, &wt).identity, "retired");

        // Another root still can't take over the container.
        assert!(matches!(
            f.store.attach_derived_parent(attach_request(
                &container,
                "pj-beta",
                &other,
                &other_epoch
            )),
            Err(RegistryError::Domain { code, .. }) if code == "container_foreign"
        ));
        let request = attach_request(&container, "pj-alpha", &root, &epoch);
        let attached = f.store.attach_derived_parent(request.clone()).unwrap();
        assert_eq!(result(&attached)["noop"], false);
        let record = first_record(&f, &wt);
        assert_eq!(
            (record.identity, record.approval.state),
            ("bound", "approved")
        );
        let repeated = f.store.attach_derived_parent(request).unwrap();
        assert_eq!(result(&repeated)["noop"], true);
        assert!(f.store.verify().unwrap().replay.ok);
    }

    #[test]
    fn rebuild_reproduces_bindings_retirements_and_approvals() {
        let f = store("rebuild");
        let a = repo(&f, "alpha", Some("git@github.com:cortexkit/alpha.git"));
        let b = repo(&f, "beta", None);
        f.store
            .register(RegisterRequest {
                project_id: Some("pj-two".into()),
                name: "two".into(),
                roots: vec![a.clone(), b.clone()],
                ..Default::default()
            })
            .unwrap();
        f.store.bind_unbound_roots("test").unwrap();
        f.store.approve_root(&a, "test").unwrap();
        fs::write(
            Path::new(&b).join(".git").join(INCARNATION_FILE),
            format!("{}\n", "d".repeat(64)),
        )
        .unwrap();
        bind(&f, &b);
        let before = serde_json::to_string(&f.store.enumerate(None).unwrap()).unwrap();
        f.store.rebuild().unwrap();
        let after = serde_json::to_string(&f.store.enumerate(None).unwrap()).unwrap();
        assert_eq!(before, after);
        let retired: i64 = f
            .store
            .read(|conn| {
                conn.query_row(
                    "SELECT COUNT(*) FROM retired_binding WHERE reason='replaced'",
                    [],
                    |r| r.get(0),
                )
            })
            .unwrap();
        assert_eq!(retired, 1);
    }

    #[test]
    fn remotes_name_github_owner_and_repo_in_every_url_form() {
        for url in [
            "git@github.com:cortexkit/alpha.git",
            "https://github.com/cortexkit/alpha",
            "https://github.com/cortexkit/alpha.git/",
            "ssh://git@github.com/cortexkit/alpha.git",
        ] {
            assert_eq!(
                parse_github_url(url),
                Some(("cortexkit".into(), "alpha".into())),
                "{url}"
            );
        }
        for url in [
            "git@gitlab.com:a/b.git",
            "https://github.com/onlyowner",
            "https://github.com/a/b/c",
        ] {
            assert_eq!(parse_github_url(url), None, "{url}");
        }
    }

    #[test]
    fn github_http_remotes_accept_userinfo_and_never_expose_it() {
        for url in [
            "https://user@github.com/owner/repo.git",
            "https://user:token@github.com/owner/repo",
            "https://x-access-token@github.com/owner/repo.git",
            "https://user@github.com/owner/repo.git/",
            "http://user@github.com/owner/repo",
            "http://user:token@github.com/owner/repo.git",
        ] {
            assert_eq!(
                parse_github_url(url),
                Some(("owner".into(), "repo".into())),
                "{url}"
            );
            let key = crate::project_folder::source_key(Some(url), "label");
            assert_eq!(
                (key.kind.as_str(), key.root_key.as_str()),
                ("remote", "owner/repo"),
                "{url}"
            );
        }
        for url in [
            "https://@github.com/owner/repo",
            "http://@github.com/owner/repo",
            "https://evil.com/@github.com/owner/repo",
            "https://user/x@github.com/owner/repo",
            "https://evil.com?@github.com/owner/repo",
            "https://evil.com#@github.com/owner/repo",
            "https://evil.com\\@github.com/owner/repo",
            "https://a@b@github.com/owner/repo",
            "https://us er@github.com/owner/repo",
            "https://us\ter@github.com/owner/repo",
            "https://us\u{7}er@github.com/owner/repo",
            "https://user@evil.com/owner/repo",
            "https://user@github.com.evil.com/owner/repo",
            "https://github.com@evil.com/owner/repo",
            "https://user@github.com",
            "https://user@github.com/onlyowner",
            "https://user@github.com/owner/repo/extra",
        ] {
            assert_eq!(parse_github_url(url), None, "{url:?}");
        }
    }

    #[test]
    fn checkout_remote_with_a_token_reports_only_owner_and_repo() {
        let f = store("remote-userinfo");
        let root = repo(
            &f,
            "alpha",
            Some("https://person:secret-token@github.com/owner/repo.git"),
        );
        let remotes = github_remotes(Path::new(&root)).unwrap();
        assert_eq!(
            serde_json::to_value(&remotes).unwrap(),
            json!([{"name":"origin","owner":"owner","repo":"repo","owned":true}])
        );
    }

    fn token_of(root: &str) -> String {
        fs::read_to_string(Path::new(root).join(".git").join(INCARNATION_FILE))
            .unwrap()
            .trim_end()
            .to_string()
    }

    fn attach_request(
        container: &str,
        project: &str,
        source: &str,
        epoch: &str,
    ) -> AttachDerivedParentRequest {
        AttachDerivedParentRequest {
            project_id: project.into(),
            root: source.into(),
            incarnation: token_of(source),
            registration_epoch: epoch.into(),
            container: container.into(),
            actor: None,
        }
    }

    fn attach(f: &Fixture, container: &str, project: &str, source: &str, epoch: &str) {
        f.store
            .attach_derived_parent(attach_request(container, project, source, epoch))
            .unwrap();
    }

    // ---- Goldens -------------------------------------------------------
    //
    // The reply shapes prefrontal's decoder is tested against. Every file is
    // produced here by the real producer and compared byte for byte; `UPDATE_GOLDENS=1 cargo test`
    // rewrites them. The fixture's real temp path is replaced by `/fixture`,
    // and ids hashed from a path are re-derived from the replaced path, so a
    // golden is internally consistent.

    fn golden_dir() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden/resolve")
    }

    struct Normalizer {
        real: String,
        paths: Vec<String>,
    }

    fn fixture_path(real: &str, path: &str) -> String {
        let relative = Path::new(path).strip_prefix(real).unwrap();
        let mut fake = "/fixture".to_owned();
        for component in relative.components() {
            fake.push('/');
            fake.push_str(component.as_os_str().to_str().unwrap());
        }
        fake
    }

    fn json_string_contents(value: &str) -> String {
        let encoded = serde_json::to_string(value).unwrap();
        encoded[1..encoded.len() - 1].to_owned()
    }

    pub(super) fn normalize_paths(mut text: String, real: &str, paths: &[String]) -> String {
        let mut replacements = Vec::new();
        for path in paths {
            let canonical = RegistryStore::canonical_query_path(Path::new(path))
                .unwrap()
                .0;
            let fake = fixture_path(real, &canonical);
            text = text.replace(
                &implicit_project_id(&canonical),
                &implicit_project_id(&fake),
            );
            for spelling in [path, &canonical] {
                replacements.push((json_string_contents(spelling), json_string_contents(&fake)));
            }
        }
        // Replace longer paths first so a parent cannot consume a nested path's prefix.
        replacements.sort_by_key(|(from, _)| std::cmp::Reverse(from.len()));
        for (from, to) in replacements {
            text = text.replace(&from, &to);
        }
        text.replace(
            &json_string_contents(real),
            &json_string_contents("/fixture"),
        )
    }

    impl Normalizer {
        fn apply(&self, value: &impl Serialize) -> String {
            let text = serde_json::to_string_pretty(&json!({ "result": value })).unwrap();
            normalize_paths(text, &self.real, &self.paths) + "\n"
        }
    }

    fn check(name: &str, text: &str, mismatches: &mut Vec<String>) {
        let path = golden_dir().join(name);
        if std::env::var("UPDATE_GOLDENS").as_deref() == Ok("1") {
            let path = std::env::var_os("ENTO_CORE_GOLDENS_OUTPUT")
                .map(|output| PathBuf::from(output).join(name))
                .unwrap_or(path);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(&path, text).unwrap();
            return;
        }
        match fs::read_to_string(&path) {
            Ok(expected) if expected == text => {}
            Ok(_) => mismatches.push(format!("{name} differs from the producer's output")),
            Err(error) => mismatches.push(format!("{name}: {error}")),
        }
    }

    #[test]
    fn resolve_and_enumerate_replies_match_the_committed_goldens() {
        let mut f = Fixture::new("golden");
        f.store.use_sequential_ids();
        let real = RegistryStore::canonical_mutation_root(f.root.to_str().unwrap()).unwrap();
        let home = repo(
            &f,
            "openai-auth",
            Some("git@github.com:cortexkit/openai-auth.git"),
        );
        let second = repo(
            &f,
            "common-auth",
            Some("https://github.com/cortexkit/common-auth.git"),
        );
        let lone = repo(&f, "lone", None);
        let plain = f.dir("plain-folder");
        let unregistered = repo(&f, "unregistered", None);
        let container = f.dir("worktrees");
        let wt = child_path(&container, &["task-1"]);
        let sub = child_dir(&home, &["src", "lib"]);
        fs::create_dir_all(&sub).unwrap();
        let missing = child_path(&real, &["does-not-exist"]);

        f.store
            .register(RegisterRequest {
                project_id: Some("pj-openai-auth".into()),
                name: "openai-auth".into(),
                roots: vec![home.clone(), second.clone()],
                ..Default::default()
            })
            .unwrap();
        register(&f, "pj-lone", lone.clone());
        register(&f, "pj-plain", plain.clone());

        let normalizer = Normalizer {
            real: real.clone(),
            paths: vec![
                home.clone(),
                second.clone(),
                lone.clone(),
                plain.clone(),
                unregistered.clone(),
                wt.clone(),
                sub.clone(),
                missing.clone(),
            ],
        };
        let mut mismatches = Vec::new();

        f.store.bind_unbound_roots("test").unwrap();
        f.store.approve_root(&home, "test").unwrap();
        let home_epoch = f
            .store
            .read(|conn| active_binding(conn, &home))
            .unwrap()
            .unwrap()
            .epoch;
        attach(&f, &container, "pj-openai-auth", &home, &home_epoch);
        worktree(&home, &wt, "task-1");

        check(
            "resolve-root.json",
            &normalizer.apply(&f.store.resolve(&home).unwrap()),
            &mut mismatches,
        );
        check(
            "resolve-walk.json",
            &normalizer.apply(&f.store.resolve(&sub).unwrap()),
            &mut mismatches,
        );
        check(
            "resolve-containment.json",
            &normalizer.apply(&f.store.resolve(&wt).unwrap()),
            &mut mismatches,
        );
        check(
            "resolve-implicit.json",
            &normalizer.apply(&f.store.resolve(&unregistered).unwrap()),
            &mut mismatches,
        );
        check(
            "resolve-no-project.json",
            &normalizer.apply(&f.store.resolve(&missing).unwrap()),
            &mut mismatches,
        );
        check(
            "resolve-plain-folder.json",
            &normalizer.apply(&f.store.resolve(&plain).unwrap()),
            &mut mismatches,
        );
        let parked = child_path(&real, &["parked-plain-folder"]);
        fs::rename(&plain, &parked).unwrap();
        check(
            "resolve-unverifiable.json",
            &normalizer.apply(&f.store.resolve(&plain).unwrap()),
            &mut mismatches,
        );
        fs::rename(&parked, &plain).unwrap();
        check(
            "resolve-project-id-alias.json",
            &normalizer.apply(
                &f.store
                    .resolve_project_id(&implicit_project_id(&lone))
                    .unwrap(),
            ),
            &mut mismatches,
        );

        let token =
            fs::read_to_string(Path::new(&home).join(".git").join(INCARNATION_FILE)).unwrap();
        let active = ExecutionBinding {
            root: home.clone(),
            incarnation: token.trim_end().to_string(),
            registration_epoch: home_epoch.clone(),
        };
        check(
            "resolve-binding-active.json",
            &normalizer.apply(&f.store.resolve_with_binding(&home, Some(&active)).unwrap()),
            &mut mismatches,
        );

        let lone_token =
            fs::read_to_string(Path::new(&lone).join(".git").join(INCARNATION_FILE)).unwrap();
        let lone_epoch = f
            .store
            .read(|conn| active_binding(conn, &lone))
            .unwrap()
            .unwrap()
            .epoch;
        let retired = ExecutionBinding {
            root: lone.clone(),
            incarnation: lone_token.trim_end().to_string(),
            registration_epoch: lone_epoch,
        };
        remove(&f, "pj-lone");
        register(&f, "pj-lone-2", lone.clone());
        f.store.bind_unbound_roots("test").unwrap();
        check(
            "resolve-binding-retired.json",
            &normalizer.apply(&f.store.resolve_with_binding(&lone, Some(&retired)).unwrap()),
            &mut mismatches,
        );

        fs::write(
            Path::new(&second).join(".git").join(INCARNATION_FILE),
            format!("{}\n", "c".repeat(64)),
        )
        .unwrap();
        check(
            "resolve-replaced.json",
            &normalizer.apply(&f.store.resolve(&second).unwrap()),
            &mut mismatches,
        );

        let mut listed = f.store.enumerate(None).unwrap();
        for (index, record) in listed
            .projects
            .iter_mut()
            .flat_map(|project| project.root_records.iter_mut().flatten())
            .enumerate()
        {
            let (generation, _) = crate::root_revision::Revision::parse(
                record.registration_revision.as_deref().unwrap(),
            )
            .unwrap();
            assert_eq!(generation, listed.generation);
            // The real hash includes scratch paths and journal timestamps.
            record.registration_revision = Some(format!("rev1:{generation}:{:032x}", index + 1));
        }
        check(
            "enumerate.json",
            &normalizer.apply(&listed),
            &mut mismatches,
        );
        assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
    }
}

#[cfg(test)]
mod root_membership_tests {
    use super::tests::{child_dir, child_path};
    use super::*;
    use crate::mutations::tests::{register, result, Fixture};
    use crate::{RegisterRequest, RemoveRequest};

    fn repo(f: &Fixture, name: &str, remote: Option<&str>) -> String {
        let root = f.dir(name);
        let git = Path::new(&root).join(".git");
        fs::create_dir_all(&git).unwrap();
        let mut config = String::new();
        if let Some(url) = remote {
            config.push_str(&format!("[remote \"origin\"]\n\turl = {url}\n"));
        }
        fs::write(git.join("config"), config).unwrap();
        root
    }

    fn store(label: &str) -> Fixture {
        let mut f = Fixture::new(label);
        f.store.use_sequential_ids();
        f
    }

    fn add(f: &Fixture, project: &str, root: &str) -> Result<Vec<u8>, RegistryError> {
        f.store.add_root(AddRootRequest {
            project_id: project.into(),
            root: root.into(),
            actor: None,
            label: None,
        })
    }

    fn refused(outcome: Result<Vec<u8>, RegistryError>, code: &str) {
        let error = outcome.expect_err("expected a refusal");
        assert!(
            error.to_string().starts_with(code),
            "expected {code}, got {error}"
        );
    }

    fn epoch_of(f: &Fixture, root: &str) -> String {
        f.store
            .read(|conn| active_binding(conn, root))
            .unwrap()
            .unwrap()
            .epoch
    }

    fn token(root: &str) -> String {
        fs::read_to_string(Path::new(root).join(".git").join(INCARNATION_FILE))
            .unwrap()
            .trim_end()
            .to_string()
    }

    #[test]
    fn add_root_joins_a_project_unbound_and_unapproved_and_refuses_what_it_must() {
        let f = store("add");
        let home = repo(&f, "home", Some("git@github.com:cortexkit/home.git"));
        let second = repo(&f, "second", None);
        let other = repo(&f, "other", Some("git@github.com:cortexkit/shared.git"));
        register(&f, "pj-home", home.clone());
        register(&f, "pj-other", other.clone());
        let joined = result(&add(&f, "pj-home", &second).unwrap());
        assert_eq!(joined["noop"], false);
        let reply = f.store.resolve(&second).unwrap();
        assert_eq!(reply.project_id, "pj-home");
        let records = &reply.root_fields.unwrap().root_records;
        assert_eq!(records.len(), 2);
        let added = records.iter().find(|r| r.root == second).unwrap();
        assert_eq!(
            (added.identity, added.approval.state),
            ("unbound", "unapproved")
        );
        assert_eq!(result(&add(&f, "pj-home", &second).unwrap())["noop"], true);

        match add(&f, "pj-home", &other).expect_err("expected a root conflict") {
            RegistryError::Domain { code, detail, .. } => {
                assert_eq!(code, "root_conflict");
                assert_eq!(detail, Some(json!({"project_id": "pj-other"})));
            }
            error => panic!("expected a domain refusal, got {error:?}"),
        }
        let inner = child_dir(&home, &["packages", "inner"]);
        fs::create_dir_all(&inner).unwrap();
        refused(add(&f, "pj-home", &inner), "root_nested");
        refused(add(&f, "pj-other", &f.dir("")), "root_nested");
        let clone = repo(
            &f,
            "shared-clone",
            Some("https://github.com/cortexkit/shared"),
        );
        refused(add(&f, "pj-home", &clone), "repository_owned");
        refused(add(&f, "pj-missing", &repo(&f, "loose", None)), "not_found");
    }

    #[test]
    fn remove_root_retires_the_binding_revokes_its_containers_and_keeps_the_last_root() {
        let f = store("remove-root");
        let home = repo(&f, "home", None);
        let second = repo(&f, "second", None);
        register(&f, "pj-home", home.clone());
        add(&f, "pj-home", &second).unwrap();
        f.store.bind_unbound_roots("test").unwrap();
        f.store.approve_root(&second, "test").unwrap();
        let epoch = epoch_of(&f, &second);
        let container = f.dir("containers-second");
        f.store
            .attach_derived_parent(AttachDerivedParentRequest {
                project_id: "pj-home".into(),
                root: second.clone(),
                incarnation: token(&second),
                registration_epoch: epoch.clone(),
                container: container.clone(),
                actor: None,
            })
            .unwrap();
        let captured = ExecutionBinding {
            root: second.clone(),
            incarnation: token(&second),
            registration_epoch: epoch,
        };

        f.store
            .remove_root(RemoveRootRequest {
                project_id: "pj-home".into(),
                root: second.clone(),
                actor: None,
            })
            .unwrap();
        assert_eq!(f.store.resolve(&second).unwrap().via, "implicit");
        assert_eq!(
            f.store.resolve(&container).unwrap().via,
            "implicit",
            "the container is revoked with its root"
        );
        let reply = f
            .store
            .resolve_with_binding(&home, Some(&captured))
            .unwrap();
        assert_eq!(reply.root_fields.unwrap().binding_status, Some("retired"));
        refused(
            f.store.remove_root(RemoveRootRequest {
                project_id: "pj-home".into(),
                root: home.clone(),
                actor: None,
            }),
            "last_root",
        );

        let before = serde_json::to_string(&f.store.enumerate(None).unwrap()).unwrap();
        f.store.rebuild().unwrap();
        assert_eq!(
            before,
            serde_json::to_string(&f.store.enumerate(None).unwrap()).unwrap()
        );
    }

    #[test]
    fn project_approval_covers_every_root_and_refuses_an_unidentified_one() {
        let f = store("approve-project");
        let home = repo(&f, "home", None);
        let second = f.dir("no-git-yet");
        register(&f, "pj-home", home.clone());
        f.store.bind_unbound_roots("test").unwrap();
        // Adding a root without binding it first blocks approval for the
        // whole project, including the root that already has a binding.
        f.store
            .add_root(AddRootRequest {
                project_id: "pj-home".into(),
                root: second.clone(),
                actor: None,
                label: None,
            })
            .unwrap();
        refused(
            f.store.set_project_approval(&second, "test", true),
            "root_not_bound",
        );
        let records = f
            .store
            .trust(&home)
            .unwrap()
            .root_fields
            .unwrap()
            .root_records;
        assert!(records.iter().all(|r| r.approval.state == "unapproved"));

        f.store
            .remove_root(RemoveRootRequest {
                project_id: "pj-home".into(),
                root: second.clone(),
                actor: None,
            })
            .unwrap();
        let third = repo(&f, "third", None);
        f.store
            .add_root(AddRootRequest {
                project_id: "pj-home".into(),
                root: third.clone(),
                actor: None,
                label: None,
            })
            .unwrap();
        f.store.bind_unbound_roots("test").unwrap();
        let sub = child_dir(&third, &["src"]);
        fs::create_dir_all(&sub).unwrap();
        let approved = result(&f.store.set_project_approval(&sub, "test", true).unwrap());
        assert_eq!(approved["roots"].as_array().unwrap().len(), 2);
        let records = f
            .store
            .trust(&home)
            .unwrap()
            .root_fields
            .unwrap()
            .root_records;
        assert!(records.iter().all(|r| r.approval.state == "approved"));
        f.store.set_project_approval(&home, "test", false).unwrap();
        let records = f
            .store
            .trust(&home)
            .unwrap()
            .root_fields
            .unwrap()
            .root_records;
        assert!(records.iter().all(|r| r.approval.state == "unapproved"));
        refused(
            f.store
                .set_project_approval(&f.dir("elsewhere"), "test", true),
            "not_found",
        );
    }

    /// Run `check` while the checkout at `root` is somewhere else, optionally
    /// with a different checkout in its place, then put the original back.
    fn while_away(f: &Fixture, root: &str, replaced: bool, check: impl FnOnce()) {
        let away = child_path(&f.dir("away"), &["checkout"]);
        fs::rename(root, &away).unwrap();
        if replaced {
            fs::create_dir_all(Path::new(root).join(".git")).unwrap();
        }
        check();
        if replaced {
            fs::remove_dir_all(root).unwrap();
        }
        fs::rename(&away, root).unwrap();
    }

    fn root_states(f: &Fixture, path: &str) -> Vec<(String, &'static str, &'static str)> {
        f.store
            .trust(path)
            .unwrap()
            .root_fields
            .unwrap()
            .root_records
            .into_iter()
            .map(|record| (record.root, record.identity, record.approval.state))
            .collect()
    }

    #[test]
    fn unapproving_a_project_covers_a_root_that_is_away_or_replaced() {
        for replaced in [false, true] {
            for from_missing_root in [false, true] {
                let f = store("unapprove-project-away");
                let home = repo(&f, "home", None);
                let second = repo(&f, "second", None);
                let unbound = repo(&f, "unbound", None);
                register(&f, "pj-home", home.clone());
                add(&f, "pj-home", &second).unwrap();
                f.store.bind_unbound_roots("test").unwrap();
                f.store.set_project_approval(&home, "test", true).unwrap();
                add(&f, "pj-home", &unbound).unwrap();

                while_away(&f, &second, replaced, || {
                    let path = if from_missing_root { &second } else { &home };
                    let reply = f.store.set_project_approval(path, "test", false).unwrap();
                    assert_eq!(
                        result(&reply),
                        json!({"projectId": "pj-home", "roots": [
                            {"root": home, "registrationEpoch": epoch_of(&f, &home), "noop": false},
                            {"root": second, "registrationEpoch": epoch_of(&f, &second), "noop": false},
                        ]})
                    );
                });
                assert_eq!(
                    root_states(&f, &home),
                    [
                        (home, "bound", "unapproved"),
                        (second, "bound", "unapproved"),
                        (unbound, "unbound", "unapproved"),
                    ]
                );
                assert!(f.store.verify().unwrap().replay.ok);
            }
        }
    }

    #[test]
    fn unapproving_a_root_works_while_it_is_away_or_replaced() {
        for replaced in [false, true] {
            let f = store("unapprove-root-away");
            let home = repo(&f, "home", None);
            register(&f, "pj-home", home.clone());
            f.store.bind_unbound_roots("test").unwrap();
            f.store.approve_root(&home, "test").unwrap();
            while_away(&f, &home, replaced, || {
                for noop in [false, true] {
                    let reply = result(&f.store.unapprove_root(&home, "test").unwrap());
                    assert_eq!(reply["registrationEpoch"], epoch_of(&f, &home));
                    assert_eq!(reply["noop"], noop);
                }
            });
            assert_eq!(
                root_states(&f, &home),
                [(home.clone(), "bound", "unapproved")]
            );
            assert!(f.store.verify().unwrap().replay.ok);
        }
    }

    #[test]
    fn unapproving_works_while_the_folder_cannot_be_read() {
        for whole_project in [false, true] {
            let f = store("unapprove-stalled");
            let home = repo(&f, "home", None);
            register(&f, "pj-home", home.clone());
            f.store.bind_unbound_roots("test").unwrap();
            f.store.approve_root(&home, "test").unwrap();
            let epoch = epoch_of(&f, &home);
            let (release, stalled) = std::sync::mpsc::channel::<()>();
            RegistryStore::before_root_read(home.clone(), move || {
                let _ = stalled.recv();
            });
            if whole_project {
                f.store.set_project_approval(&home, "test", false).unwrap();
            } else {
                f.store.unapprove_root(&home, "test").unwrap();
            }
            let approval = f.store.read(|conn| approval_for(conn, &epoch)).unwrap();
            assert_eq!(approval, unapproved());
            drop(release);
        }
    }

    /// Pins the attach contract that callers decode: the request, the success
    /// and no-op replies, and one refusal per code, each produced by
    /// `attach_derived_parent` itself. `UPDATE_GOLDENS=1` rewrites the files;
    /// otherwise each is byte-compared.
    #[test]
    fn attach_replies_match_the_committed_goldens() {
        let f = store("attach-golden");
        let real = RegistryStore::canonical_mutation_root(f.root.to_str().unwrap()).unwrap();
        let home = repo(&f, "home", None);
        let other = repo(&f, "other", None);
        register(&f, "pj-home", home.clone());
        register(&f, "pj-other", other.clone());
        f.store.bind_unbound_roots("test").unwrap();
        f.store.approve_root(&home, "test").unwrap();
        let epoch = epoch_of(&f, &home);
        let container = f.dir("worktrees");
        let good = AttachDerivedParentRequest {
            project_id: "pj-home".into(),
            root: home.clone(),
            incarnation: token(&home),
            registration_epoch: epoch.clone(),
            container: container.clone(),
            actor: Some("prefrontal-core".into()),
        };
        let normalize = |text: String| {
            super::tests::normalize_paths(
                text,
                &real,
                &[
                    home.clone(),
                    other.clone(),
                    container.clone(),
                    child_path(&container, &["inner"]),
                    child_path(&real, &["worktrees-2"]),
                    child_path(&real, &["nowhere"]),
                    child_path(&real, &["missing-container"]),
                ],
            )
        };
        let mut files: Vec<(String, String)> = Vec::new();
        let pretty = |bytes: &[u8]| {
            let value: Value = serde_json::from_slice(bytes).unwrap();
            serde_json::to_string_pretty(&value).unwrap() + "\n"
        };
        files.push((
            "attach-request.json".into(),
            serde_json::to_string_pretty(
                &json!({"method": "attach_derived_parent", "params": good}),
            )
            .unwrap()
                + "\n",
        ));
        files.push((
            "attach-ok.json".into(),
            pretty(&f.store.attach_derived_parent(good.clone()).unwrap()),
        ));
        files.push((
            "attach-noop.json".into(),
            pretty(&f.store.attach_derived_parent(good.clone()).unwrap()),
        ));

        let refuse = |request: AttachDerivedParentRequest| -> Value {
            match f.store.attach_derived_parent(request) {
                Err(RegistryError::Domain { code, message, .. }) => {
                    json!({"code": code, "message": message})
                }
                other => panic!("expected a refusal, got {other:?}"),
            }
        };
        let with = |edit: &dyn Fn(&mut AttachDerivedParentRequest)| {
            let mut request = good.clone();
            request.container = f.dir("worktrees-2");
            edit(&mut request);
            request
        };
        let mut refusals = serde_json::Map::new();
        refusals.insert(
            "root_not_registered".into(),
            refuse(with(&|r| r.root = child_path(&real, &["nowhere"]))),
        );
        refusals.insert(
            "root_conflict".into(),
            refuse(with(&|r| r.root = other.clone())),
        );
        refusals.insert(
            "binding_stale".into(),
            refuse(with(&|r| r.registration_epoch = "0".repeat(32))),
        );
        refusals.insert(
            "incarnation_mismatch".into(),
            refuse(with(&|r| r.incarnation = "f".repeat(64))),
        );
        refusals.insert("container_foreign".into(), {
            let mut request = good.clone();
            request.project_id = "pj-other".into();
            request.root = other.clone();
            request.incarnation = token(&other);
            request.registration_epoch = epoch_of(&f, &other);
            f.store.approve_root(&other, "test").unwrap();
            refuse(request)
        });
        refusals.insert("container_overlaps".into(), {
            let nested = child_dir(&container, &["inner"]);
            fs::create_dir_all(&nested).unwrap();
            refuse(with(&|r| r.container = nested.clone()))
        });
        refusals.insert(
            "root_not_found".into(),
            refuse(with(&|r| {
                r.container = child_path(&real, &["missing-container"])
            })),
        );
        refusals.insert("binding_unapproved".into(), {
            f.store.unapprove_root(&home, "test").unwrap();
            let refusal = refuse(with(&|_| {}));
            f.store.approve_root(&home, "test").unwrap();
            refusal
        });
        refusals.insert("root_replaced".into(), {
            let path = Path::new(&home).join(".git").join(INCARNATION_FILE);
            let original = fs::read_to_string(&path).unwrap();
            fs::write(&path, format!("{}\n", "e".repeat(64))).unwrap();
            let refusal = refuse(with(&|_| {}));
            fs::write(&path, original).unwrap();
            refusal
        });
        refusals.insert("binding_retired".into(), {
            f.store
                .remove(RemoveRequest {
                    project_id: Some("pj-home".into()),
                    ..Default::default()
                })
                .unwrap();
            f.store
                .register(RegisterRequest {
                    project_id: Some("pj-home-2".into()),
                    name: "pj-home-2".into(),
                    roots: vec![home.clone()],
                    ..Default::default()
                })
                .unwrap();
            f.store.bind_unbound_roots("test").unwrap();
            refuse(with(&|r| r.project_id = "pj-home-2".into()))
        });
        files.push((
            "attach-refusals.json".into(),
            serde_json::to_string_pretty(&Value::Object(refusals)).unwrap() + "\n",
        ));

        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden/attach");
        let mut mismatches = Vec::new();
        for (name, text) in files {
            let text = normalize(text);
            let path = dir.join(&name);
            if std::env::var("UPDATE_GOLDENS").as_deref() == Ok("1") {
                fs::create_dir_all(&dir).unwrap();
                fs::write(&path, &text).unwrap();
            } else {
                let expected = fs::read_to_string(&path).ok();
                if expected.as_deref() != Some(text.as_str()) {
                    mismatches.push(format!("{name}: expected {expected:?}, produced {text:?}"));
                }
            }
        }
        assert!(
            mismatches.is_empty(),
            "differ from the producer: {mismatches:?}"
        );
    }

    #[test]
    fn derived_parent_attach_is_epoch_scoped_and_idempotent() {
        let f = store("attach");
        let home = repo(&f, "home", None);
        register(&f, "pj-home", home.clone());
        let epoch = {
            f.store.bind_unbound_roots("test").unwrap();
            epoch_of(&f, &home)
        };
        let container = f.dir("containers");
        let request = |container: &str, epoch: &str| AttachDerivedParentRequest {
            project_id: "pj-home".into(),
            root: home.clone(),
            incarnation: token(&home),
            registration_epoch: epoch.into(),
            container: container.into(),
            actor: None,
        };
        refused(
            f.store.attach_derived_parent(request(&container, &epoch)),
            "binding_unapproved",
        );
        f.store.approve_root(&home, "test").unwrap();
        assert_eq!(
            result(
                &f.store
                    .attach_derived_parent(request(&container, &epoch))
                    .unwrap()
            )["noop"],
            false
        );
        assert_eq!(
            result(
                &f.store
                    .attach_derived_parent(request(&container, &epoch))
                    .unwrap()
            )["noop"],
            true
        );
        refused(
            f.store
                .attach_derived_parent(request(&container, "0".repeat(32).as_str())),
            "binding_stale",
        );
        let nested = child_dir(&container, &["inner"]);
        fs::create_dir_all(&nested).unwrap();
        refused(
            f.store.attach_derived_parent(request(&nested, &epoch)),
            "container_overlaps",
        );
        let inside_root = child_dir(&home, &["sub-container"]);
        fs::create_dir_all(&inside_root).unwrap();
        refused(
            f.store.attach_derived_parent(request(&inside_root, &epoch)),
            "container_overlaps",
        );

        // Remove and re-add the unchanged checkout: it keeps its incarnation
        // token but gets a new registration epoch. The old epoch is retired,
        // so attaching under it is refused by name.
        f.store
            .remove(RemoveRequest {
                project_id: Some("pj-home".into()),
                ..Default::default()
            })
            .unwrap();
        f.store
            .register(RegisterRequest {
                project_id: Some("pj-home-2".into()),
                name: "pj-home-2".into(),
                roots: vec![home.clone()],
                ..Default::default()
            })
            .unwrap();
        f.store.bind_unbound_roots("test").unwrap();
        f.store.approve_root(&home, "test").unwrap();
        let fresh = f.dir("containers-2");
        let mut stale_req = request(&fresh, &epoch);
        stale_req.project_id = "pj-home-2".into();
        refused(f.store.attach_derived_parent(stale_req), "binding_retired");
        let new_epoch = epoch_of(&f, &home);
        let mut fresh_req = request(&fresh, &new_epoch);
        fresh_req.project_id = "pj-home-2".into();
        f.store.attach_derived_parent(fresh_req).unwrap();
    }
}

#[cfg(test)]
mod root_read_limit_tests {
    use super::*;
    use std::sync::mpsc;

    static JOIN_WATCHERS: Mutex<BTreeMap<String, mpsc::Sender<Instant>>> =
        Mutex::new(BTreeMap::new());

    fn watch_join(root: &str) -> mpsc::Receiver<Instant> {
        let (joined, watcher) = mpsc::channel();
        assert!(JOIN_WATCHERS
            .lock()
            .unwrap()
            .insert(root.to_owned(), joined)
            .is_none());
        watcher
    }

    pub(super) fn notify_join(root: &str, deadline: Instant) {
        if let Some(watcher) = JOIN_WATCHERS.lock().unwrap().remove(root) {
            let _ = watcher.send(deadline);
        }
    }

    fn hold_read(root: &str) -> (mpsc::Receiver<()>, mpsc::Sender<()>, Arc<AtomicU64>) {
        let (entered, pending) = mpsc::channel();
        let (release, stalled) = mpsc::channel();
        let calls = Arc::new(AtomicU64::new(0));
        let count = Arc::clone(&calls);
        RegistryStore::before_root_read(root.to_owned(), move || {
            count.fetch_add(1, Ordering::SeqCst);
            entered.send(()).unwrap();
            let _ = stalled.recv();
        });
        (pending, release, calls)
    }

    // The first worker consumed its hook. Rearm it to count any extra worker.
    fn count_extra_read(root: &str, calls: &Arc<AtomicU64>) {
        let calls = Arc::clone(calls);
        RegistryStore::before_root_read(root.to_owned(), move || {
            calls.fetch_add(1, Ordering::SeqCst);
        });
    }

    fn location_reader(root: &str) -> std::thread::JoinHandle<Option<IdentityReason>> {
        let root = root.to_owned();
        std::thread::spawn(move || root_location(&root).err().map(|failure| failure.reason))
    }

    fn is_stuck(root: &str) -> bool {
        active_root_reads()
            .get(root)
            .is_some_and(|read| matches!(*read.phase(), RootReadPhase::Abandoned))
    }

    #[test]
    fn concurrent_reads_of_one_root_share_one_filesystem_answer() {
        let fixture = crate::mutations::tests::Fixture::new("root-concurrent");
        let root = super::tests::child_path(&fixture.dir("checkouts"), &["missing"]);
        let (entered, release, calls) = hold_read(&root);
        let first = location_reader(&root);
        entered.recv().unwrap();
        count_extra_read(&root, &calls);
        let joined = watch_join(&root);
        let second = location_reader(&root);
        joined.recv().unwrap();

        release.send(()).unwrap();
        assert_eq!(first.join().unwrap(), Some(IdentityReason::FolderMissing));
        assert_eq!(second.join().unwrap(), Some(IdentityReason::FolderMissing));
        ROOT_READ_HOOKS.lock().unwrap().remove(&root);
        assert_eq!(calls.load(Ordering::SeqCst), 1, "filesystem workers run");
    }

    #[test]
    fn concurrent_reads_of_one_root_share_the_first_deadline() {
        let fixture = crate::mutations::tests::Fixture::new("root-shared-deadline");
        let root = fixture.dir("checkout");
        let (entered, release, calls) = hold_read(&root);
        let first = location_reader(&root);
        entered.recv().unwrap();
        let deadline = active_root_reads()[&root].deadline;
        count_extra_read(&root, &calls);
        let joined = watch_join(&root);
        let second = location_reader(&root);
        assert_eq!(joined.recv().unwrap(), deadline);

        // Neither caller can get a filesystem result while the hook is held.
        assert_eq!(
            first.join().unwrap(),
            Some(IdentityReason::FolderUnreadable)
        );
        assert_eq!(
            second.join().unwrap(),
            Some(IdentityReason::FolderUnreadable)
        );
        assert!(is_stuck(&root));
        ROOT_READ_HOOKS.lock().unwrap().remove(&root);
        assert_eq!(calls.load(Ordering::SeqCst), 1, "filesystem workers run");
        release.send(()).unwrap();
    }

    #[test]
    fn different_roots_read_independently() {
        let fixture = crate::mutations::tests::Fixture::new("root-independent");
        let held = fixture.dir("held");
        let other = super::tests::child_path(&fixture.dir("other"), &["missing"]);
        let (entered, release, _) = hold_read(&held);
        let first = location_reader(&held);
        entered.recv().unwrap();
        assert_eq!(
            location_reader(&other).join().unwrap(),
            Some(IdentityReason::FolderMissing)
        );
        release.send(()).unwrap();
        assert_eq!(first.join().unwrap(), None);
    }

    #[test]
    fn a_different_operation_waits_and_uses_the_time_left_on_the_root() {
        let fixture = crate::mutations::tests::Fixture::new("root-different-operation");
        let root = fixture.dir("checkout");
        let (entered, release, _) = hold_read(&root);
        let first = location_reader(&root);
        entered.recv().unwrap();
        let deadline = active_root_reads()[&root].deadline;

        let (next_entered, next_release, _) = hold_read(&root);
        let joined = watch_join(&root);
        let path = root.clone();
        let second = std::thread::spawn(move || read_root(&path, |_| 42));
        assert_eq!(joined.recv().unwrap(), deadline);
        assert!(matches!(
            next_entered.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));

        release.send(()).unwrap();
        assert_eq!(first.join().unwrap(), None);
        next_entered.recv().unwrap();
        assert_eq!(active_root_reads()[&root].deadline, deadline);
        next_release.send(()).unwrap();
        assert_eq!(second.join().unwrap().unwrap(), 42);
    }

    #[test]
    fn a_different_operation_never_runs_after_its_wait_expires() {
        let fixture = crate::mutations::tests::Fixture::new("root-different-deadline");
        let root = fixture.dir("checkout");
        let (entered, release, calls) = hold_read(&root);
        let first = location_reader(&root);
        entered.recv().unwrap();
        let deadline = active_root_reads()[&root].deadline;
        count_extra_read(&root, &calls);
        let joined = watch_join(&root);
        let path = root.clone();
        let second = std::thread::spawn(move || read_root(&path, |_| 42));
        assert_eq!(joined.recv().unwrap(), deadline);

        assert_eq!(
            first.join().unwrap(),
            Some(IdentityReason::FolderUnreadable)
        );
        assert_eq!(
            second.join().unwrap().unwrap_err().reason,
            IdentityReason::FolderUnreadable
        );
        ROOT_READ_HOOKS.lock().unwrap().remove(&root);
        assert_eq!(calls.load(Ordering::SeqCst), 1, "filesystem workers run");
        release.send(()).unwrap();
    }

    #[test]
    fn checkout_probe_reports_unreadable_before_a_stalled_filesystem_read_returns() {
        let fixture = crate::mutations::tests::Fixture::new("checkout-read-deadline");
        let root = fixture.dir("checkout");
        fs::create_dir(Path::new(&root).join(".git")).unwrap();
        let (entered, pending) = std::sync::mpsc::channel();
        let (release, stalled) = std::sync::mpsc::channel::<()>();
        RegistryStore::before_root_read(root.clone(), move || {
            entered.send(()).unwrap();
            let _ = stalled.recv();
        });
        let checkouts = Checkouts::of(&root);
        pending.recv().unwrap();
        let DiskIdentity::Unverifiable(failure) = checkouts.identity(&root) else {
            panic!("a timed-out checkout must be unverifiable");
        };
        assert_eq!(failure.reason, IdentityReason::FolderUnreadable);
        assert!(is_stuck(&root));
        release.send(()).unwrap();
    }

    #[test]
    fn bind_startup_retries_only_timed_out_registrations_without_approving() {
        struct Finished(mpsc::Sender<()>);
        impl Drop for Finished {
            fn drop(&mut self) {
                let _ = self.0.send(());
            }
        }

        let fixture = crate::mutations::tests::Fixture::new("root-stuck-bind-retry");
        let root = fixture.dir("checkout");
        let missing = fixture.dir("missing");
        let non_directory = fixture.dir("not-a-folder");
        fixture
            .store
            .register(crate::RegisterRequest {
                project_id: Some("pj-stuck".into()),
                name: "Stuck".into(),
                roots: vec![root.clone(), missing.clone(), non_directory.clone()],
                ..Default::default()
            })
            .unwrap();
        fs::remove_dir(&missing).unwrap();
        fs::remove_dir(&non_directory).unwrap();
        fs::write(&non_directory, b"fixture").unwrap();
        let deadline = || Instant::now() + Duration::from_secs(30);
        let (entered, pending) = mpsc::channel();
        let (release, stalled) = mpsc::channel::<()>();
        let (done, finished) = mpsc::channel();
        RegistryStore::before_root_read(root.clone(), move || {
            entered.send(()).unwrap();
            let _ = stalled.recv();
        });
        let result = read_root(&root, move |_| Finished(done));
        pending.recv().unwrap();
        assert_eq!(
            result.err().unwrap().reason,
            IdentityReason::FolderUnreadable
        );
        assert!(is_stuck(&root));

        // Neither another probe nor maintenance can read the folder while the
        // worker that timed out is still blocked.
        let failure = match root_location(&root) {
            Err(failure) => failure,
            Ok(_) => panic!("a stuck root must not be read again"),
        };
        assert_eq!(failure.reason, IdentityReason::FolderUnreadable);
        // A pass without time left tries every folder again, not none.
        let pass = fixture.store.bind_startup_roots(Instant::now()).unwrap();
        assert!(pass.entries.is_empty());
        assert_eq!(pass.retry.unwrap().roots.len(), 3);
        let pass = fixture.store.bind_startup_roots(deadline()).unwrap();
        assert_eq!(pass.entries.len(), 3);
        assert!(pass
            .entries
            .iter()
            .all(|entry| entry.outcome == "root_identity_unverifiable"));
        let pass = fixture
            .store
            .retry_startup_roots(pass.retry.unwrap(), deadline())
            .unwrap();
        assert_eq!(pass.entries.len(), 1);
        assert_eq!(pass.entries[0].root, root);
        assert!(is_stuck(&root));

        release.send(()).unwrap();
        // The abandoned result is dropped after its worker clears the entry.
        finished.recv().unwrap();
        assert!(!active_root_reads().contains_key(&root));
        fs::create_dir(&missing).unwrap();
        fs::remove_file(&non_directory).unwrap();
        fs::create_dir(&non_directory).unwrap();
        let pass = fixture
            .store
            .retry_startup_roots(pass.retry.unwrap(), deadline())
            .unwrap();
        assert_eq!(
            pass.entries,
            [BindReport {
                root: root.clone(),
                outcome: "bound".into()
            }]
        );
        assert!(pass.retry.is_none());
        fixture
            .store
            .read(|conn| {
                assert_eq!(
                    conn.query_row("SELECT canonical_root FROM root_binding", [], |row| row
                        .get::<_, String>(
                        0
                    ))?,
                    root
                );
                assert_eq!(
                    conn.query_row("SELECT count(*) FROM root_approval", [], |row| row
                        .get::<_, i64>(0))?,
                    0
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn bind_startup_retry_rejects_replaced_folders_and_closed_or_foreign_stores() {
        let fixture = crate::mutations::tests::Fixture::new("startup-stale-retry");
        let store = &fixture.store;
        let root = fixture.dir("checkout");
        let project = "pj-fixture";
        crate::mutations::tests::register(&fixture, project, root.clone());
        let added = store
            .read(|conn| {
                conn.query_row(
                    "SELECT added_at FROM project_root WHERE canonical_root=?1",
                    [&root],
                    |row| row.get(0),
                )
            })
            .unwrap();
        let queued = |store: &RegistryStore, prepared| StartupBindingRetries {
            store: Arc::downgrade(&store.db),
            roots: vec![StartupRoot {
                root: root.clone(),
                project: project.into(),
                added,
                prepared,
            }],
        };
        let deadline = || Instant::now() + Duration::from_secs(30);

        let prepared = store.prepare_hub_binding(&root).unwrap();
        fs::rename(&root, fixture.root.join("previous-checkout")).unwrap();
        fs::create_dir(&root).unwrap();
        let pass = store
            .retry_startup_roots(queued(store, Some(prepared)), deadline())
            .unwrap();
        assert_eq!(pass.entries[0].outcome, "root_identity_unverifiable");
        assert!(pass.retry.is_none());

        let mut stale = queued(store, None);
        stale.roots[0].project = "pj-previous".into();
        let pass = store.retry_startup_roots(stale, deadline()).unwrap();
        assert!(pass.entries.is_empty() && pass.retry.is_none());

        store.foreign.store(true, Ordering::Release);
        let pass = store
            .retry_startup_roots(queued(store, None), deadline())
            .unwrap();
        assert!(pass.entries.is_empty() && pass.retry.is_none());
        store.foreign.store(false, Ordering::Release);

        let retry = queued(store, None);
        let descriptor = store.descriptor.clone();
        drop(fixture.store);
        let reopened = RegistryStore::open(&descriptor).unwrap();
        let pass = reopened.retry_startup_roots(retry, deadline()).unwrap();
        assert!(pass.entries.is_empty() && pass.retry.is_none());
    }
}
