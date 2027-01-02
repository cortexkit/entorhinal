//! Operator-confirmed project folder writes and checkout proofs.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use rusqlite::{Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::binding::{self, BindingRow, DiskIdentity, PreparedBinding};
use crate::mutations::{append, canonical, wire_value, Action};
use crate::{
    domain, AddRootRequest, AttachRootRequest, JournalWriter, RegisterRequest, RegistryError,
    RegistryStore, RemoveRootRequest,
};

pub(crate) mod prompt;

#[derive(Clone)]
pub enum FolderWrite {
    Register(RegisterRequest),
    Attach(AttachRootRequest),
    Add(AddRootRequest),
    Remove(RemoveRootRequest),
    Approve {
        path: String,
        actor: String,
        project: bool,
    },
    ApproveChecked {
        path: String,
        expected_registration_epoch: String,
    },
    ApproveProjects(ApproveProjectsRequest),
}

pub(crate) const APPROVE_PROJECTS: &str = "approve_projects";

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApproveProjectsRequest {
    canonical_roots: Vec<String>,
    expected: BTreeSet<ProjectFolder>,
    request_key: Option<String>,
    actor: Option<String>,
}

#[derive(Clone, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "camelCase")]
struct ProjectFolder {
    project_id: String,
    root: String,
}

pub enum FolderPrecheck {
    Cached(Vec<u8>),
    Ready(Box<FolderPlan>),
}

#[derive(Clone)]
pub struct FolderPlan {
    summary: Option<String>,
    checked: CheckedFolders,
    job: Option<crate::project_folder::Registration>,
}

#[derive(Clone)]
enum CheckedFolders {
    Single(Box<SinglePlan>),
    Batch(Vec<ProjectSnapshot>),
}

#[derive(Clone)]
struct SinglePlan {
    target: Target,
    project_before: Option<Value>,
    roots: Vec<RootSnapshot>,
    parent_files: Vec<Option<String>>,
    placement: Option<crate::agent::PlacementPlan>,
    workspace: Option<crate::project_unplace::AssignmentWorkspace>,
    writes_rootless_project: bool,
}

impl FolderPlan {
    pub fn summary(&self) -> Option<&str> {
        self.summary.as_deref()
    }

    pub fn writes_rootless_project(&self) -> bool {
        matches!(&self.checked, CheckedFolders::Single(plan) if plan.writes_rootless_project)
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Serialize, Deserialize)]
pub struct Checkout {
    pub(crate) root_file: Option<String>,
    pub(crate) git_dir: Option<(String, String)>,
    pub(crate) token: Option<String>,
    reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) folder: Option<crate::workspace_approval::FolderIdentity>,
    #[serde(skip)]
    git_folder: Option<crate::workspace_approval::FolderIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reason_code: Option<binding::IdentityReason>,
    #[serde(skip)]
    timed_out: bool,
}

impl Checkout {
    pub(crate) fn read(root: &str) -> Self {
        binding::read_shared_root(
            root,
            binding::RootReadKind::ApprovalCheckout,
            Self::read_now,
        )
        .unwrap_or_else(|failure| Self {
            root_file: None,
            git_dir: None,
            token: None,
            reason: Some(failure.message),
            folder: None,
            git_folder: None,
            reason_code: Some(failure.reason),
            timed_out: failure.timed_out,
        })
    }

    fn read_now(root: &str) -> Self {
        let path = Path::new(root);
        let root_file = crate::file_id(path);
        let mut checkout = Self {
            root_file,
            git_dir: None,
            token: None,
            reason: None,
            folder: None,
            git_folder: None,
            reason_code: None,
            timed_out: false,
        };
        let common = match binding::root_location_now(root) {
            Ok(binding::RootLocation::Git(common)) => common,
            Ok(binding::RootLocation::Folder(folder)) => {
                checkout.folder = Some(folder);
                return checkout;
            }
            Err(failure) => {
                checkout.reason = Some(failure.message);
                checkout.reason_code = Some(failure.reason);
                return checkout;
            }
        };
        checkout.git_dir =
            crate::file_id(&common).map(|id| (common.to_string_lossy().into_owned(), id));
        match binding::read_token(&common) {
            DiskIdentity::Token(token, _) => checkout.token = Some(token),
            DiskIdentity::NoToken(_) => {}
            DiskIdentity::Unverifiable(failure) => {
                checkout.reason = Some(failure.message);
                checkout.reason_code = Some(failure.reason);
            }
            DiskIdentity::Folder(_) => unreachable!("read_token only reads Git tokens"),
        }
        if checkout.reason.is_none() {
            checkout.git_folder = binding::git_folder_identity_now(root);
        }
        if checkout.root_file.is_none() || checkout.git_dir.is_none() {
            checkout.reason = Some("checkout file identity is unavailable".into());
            checkout.reason_code = Some(binding::IdentityReason::GitIdentityUnavailable);
        }
        checkout
    }

    pub(crate) fn can_approve(&self) -> bool {
        self.reason.is_none()
    }

    // A binding attempt may have created the first marker between checks.
    // Only its absence may change; the root and Git directory must be the
    // same directories, and an existing marker must still match exactly.
    pub(crate) fn matches(&self, current: &Self) -> bool {
        self.root_file == current.root_file
            && self.git_dir == current.git_dir
            && self.reason == current.reason
            && self.folder == current.folder
            && (self.token.is_none() || self.token == current.token)
    }

    pub(crate) fn matches_binding(&self, bound: &BindingRow) -> bool {
        match (&self.folder, &bound.folder) {
            (None, None) => self.token.as_ref() == Some(&bound.incarnation),
            (Some(current), Some(stored)) => {
                current.matches(&stored.file_id, stored.volume_uuid.as_deref())
            }
            _ => false,
        }
    }

    fn matches_approval_binding(&self, bound: &BindingRow, exact_folder_ids: bool) -> bool {
        if !self.can_approve() {
            return false;
        }
        let disk = match (&self.token, &self.folder) {
            (Some(token), _) => DiskIdentity::Token(token.clone(), self.git_folder.clone()),
            (None, Some(folder)) => DiskIdentity::Folder(folder.clone()),
            (None, None) => DiskIdentity::NoToken(self.git_folder.clone()),
        };
        bound.matches_disk(&disk, exact_folder_ids)
    }
}

#[derive(Clone)]
struct RootSnapshot {
    root: String,
    owner: Option<(String, i64)>,
    binding: Option<BindingRow>,
    approved: Option<i64>,
    checkout: Checkout,
}

impl RootSnapshot {
    fn read(conn: &Connection, root: &str) -> Result<Self, RegistryError> {
        let owner = conn
            .query_row(
                "SELECT project_id,added_at FROM project_root WHERE canonical_root=?1",
                [root],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let binding = binding::active_binding(conn, root)?;
        let approved = match &binding {
            Some(bound) => binding::approval_for(conn, &bound.epoch)?.journal_seq,
            None => None,
        };
        Ok(Self {
            root: root.into(),
            owner,
            binding,
            approved,
            checkout: Checkout::read(root),
        })
    }

    fn matches(&self, current: &Self, approval: Option<bool>) -> bool {
        self.root == current.root
            && self.owner == current.owner
            && (self.binding == current.binding
                || approval.is_some_and(|exact_ids| self.upgraded_to(current, exact_ids)))
            && self.approved == current.approved
            && self.checkout.matches(&current.checkout)
    }

    fn upgraded_to(&self, current: &Self, exact_folder_ids: bool) -> bool {
        self.binding
            .as_ref()
            .zip(current.binding.as_ref())
            .is_some_and(|(plain, git)| {
                plain.folder.is_some()
                    && git.folder.is_none()
                    && plain.epoch == git.epoch
                    && plain.incarnation == git.incarnation
                    && plain.project_id == git.project_id
                    && current.checkout.token.as_ref() == Some(&plain.incarnation)
                    && self
                        .checkout
                        .matches_approval_binding(plain, exact_folder_ids)
                    && current
                        .checkout
                        .matches_approval_binding(plain, exact_folder_ids)
            })
    }

    fn upgrade(&self, writer: &JournalWriter<'_>) -> Result<(), RegistryError> {
        if self.checkout.git_folder.is_some()
            && self
                .binding
                .as_ref()
                .is_some_and(|bound| bound.folder.is_some())
        {
            writer.upgrade_plain_root_to_git(&self.root, None)?;
        }
        Ok(())
    }

    fn identity_failure(&self) -> Option<binding::IdentityFailure> {
        if self.checkout.folder.is_some()
            && self
                .binding
                .as_ref()
                .is_some_and(|bound| bound.folder.is_none())
        {
            Some(binding::IdentityFailure::git_became_plain())
        } else {
            self.checkout
                .reason_code
                .clone()
                .zip(self.checkout.reason.clone())
                .map(|(reason, message)| binding::IdentityFailure {
                    reason,
                    message,
                    timed_out: self.checkout.timed_out,
                })
        }
    }

    fn bound(&self, op: &str, exact_folder_ids: bool) -> Result<&BindingRow, RegistryError> {
        let replaced = self.binding.is_some() && self.checkout.can_approve();
        self.binding
            .as_ref()
            .filter(|bound| {
                self.checkout
                    .matches_approval_binding(bound, exact_folder_ids)
            })
            .ok_or_else(|| {
                if let Some(failure) = self.identity_failure() {
                    return failure.approval_refusal(&self.root);
                }
                domain(
                    if replaced && op == "approve_root" {
                        "root_replaced"
                    } else {
                        "root_not_bound"
                    },
                    format!(
                        "{} is {}; nothing is approved",
                        self.root,
                        if replaced { "replaced" } else { "not bound" }
                    ),
                )
            })
    }
}

#[derive(Clone, PartialEq, Eq)]
struct Target {
    project: String,
    name: String,
    roots: Vec<String>,
    keys: Vec<Option<crate::RootKey>>,
    parents: Vec<String>,
}

impl Target {
    fn read(
        conn: &Connection,
        project: String,
        roots: Vec<String>,
        parents: Vec<String>,
    ) -> Result<Self, RegistryError> {
        let name = conn.query_row(
            "SELECT name FROM project WHERE project_id=?1",
            [&project],
            |row| row.get(0),
        )?;
        let keys = roots
            .iter()
            .map(|root| crate::root_keys::mapped_key(conn, root))
            .collect::<Result<_, _>>()?;
        Ok(Self {
            project,
            name,
            roots,
            keys,
            parents,
        })
    }
}

#[derive(Clone)]
struct ProjectSnapshot {
    target: Target,
    before: Option<Value>,
    roots: Vec<RootSnapshot>,
}

fn approval_project(
    store: &RegistryStore,
    conn: &Connection,
    path: &str,
) -> Result<(String, Vec<String>), RegistryError> {
    let (path_input, checkouts) = crate::ResolvePath::read(path, None)?;
    let reply = store.resolve_walk_in(conn, &path_input, None, &checkouts)?;
    if !matches!(reply.via.as_str(), "root" | "walk") {
        return Err(domain(
            "not_found",
            format!("{path} is not inside a registered root"),
        ));
    }
    Ok((
        reply.project_id,
        reply
            .root_fields
            .expect("walk includes root fields")
            .root_records
            .into_iter()
            .map(|r| r.root)
            .collect(),
    ))
}

fn read_roots(conn: &Connection, paths: &[String]) -> Result<Vec<RootSnapshot>, RegistryError> {
    paths
        .iter()
        .map(|root| RootSnapshot::read(conn, root))
        .collect()
}

fn revalidate_roots(
    conn: &Connection,
    paths: &[String],
    target: &Target,
    before: &Option<Value>,
    roots: &[RootSnapshot],
    approval: Option<bool>,
) -> Result<Vec<RootSnapshot>, RegistryError> {
    if paths != target.roots || project_state(conn, &target.project)? != *before {
        return Err(stale());
    }
    let current = read_roots(conn, paths)?;
    if !roots
        .iter()
        .zip(&current)
        .all(|(old, new)| old.matches(new, approval))
    {
        return Err(stale());
    }
    Ok(current)
}

fn project_state(conn: &Connection, project: &str) -> Result<Option<Value>, RegistryError> {
    Ok(conn.query_row(
        "SELECT name,domain,workspace_id,created_at FROM project LEFT JOIN project_workspace USING(project_id) WHERE project_id=?1",
        [project], |r| Ok(json!([r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?, r.get::<_, Option<String>>(2)?, r.get::<_, i64>(3)?])),
    ).optional()?)
}

fn stale() -> RegistryError {
    domain(
        "operator_approval_stale",
        "the project or checkout changed after operator confirmation",
    )
}

fn stale_on_domain(error: RegistryError) -> RegistryError {
    if matches!(error, RegistryError::Domain { .. }) {
        stale()
    } else {
        error
    }
}

fn parent_file(path: &str) -> Result<Option<String>, RegistryError> {
    binding::root_file_id(path).map_err(|failure| failure.refusal(path))
}

pub fn quote_folder(root: &str) -> String {
    crate::prompt_text::quote_path(root)
}

pub fn folder_summary(prefix: &str, root: &str, suffix: &str) -> Option<String> {
    prompt::fit(prefix, suffix, &[vec![prompt::Folder::new("", root, "")]])
}

pub(crate) fn registration_summary(
    prefix: &str,
    source: &str,
    into: Option<&str>,
    suffix: &str,
) -> Option<String> {
    let mut names = vec![prompt::Folder::name("", source, "")];
    if let Some(into) = into {
        names.push(prompt::Folder::name(" into ", into, ""));
    }
    // Names are not paths and must not be made relative to the operator's home.
    prompt::fit_with_home(prefix, suffix, &[names], Vec::new)
}

fn root_folders<'a>(
    roots: impl Iterator<Item = &'a str>,
) -> impl Iterator<Item = prompt::Folder<'a>> {
    roots
        .enumerate()
        .map(|(i, root)| prompt::Folder::new(if i == 0 { ": " } else { ", " }, root, ""))
}

fn folder_layouts<'a>(roots: &'a [String], parents: &'a [String]) -> Vec<Vec<prompt::Folder<'a>>> {
    let parents = || {
        parents
            .iter()
            .map(|parent| prompt::Folder::new(" (worker container ", parent, ")"))
    };
    let mut layouts = vec![root_folders(roots.iter().map(String::as_str))
        .chain(parents())
        .collect()];
    // State the shared ancestor once rather than repeating a long absolute
    // path in the prompt. Each suffix still names its whole path below it.
    if let [first, _, ..] = roots {
        if let Some(parent) = Path::new(first).ancestors().skip(1).find(|parent| {
            roots
                .iter()
                .all(|root| Path::new(root).starts_with(parent) && Path::new(root) != *parent)
        }) {
            let suffixes = roots.iter().map(|root| {
                Path::new(root)
                    .strip_prefix(parent)
                    .unwrap()
                    .to_str()
                    .unwrap()
            });
            layouts.push(
                root_folders(suffixes)
                    .zip(roots)
                    .map(|(folder, root)| folder.with_full_path(root))
                    .chain([prompt::Folder::new(" in ", parent.to_str().unwrap(), "")])
                    .chain(parents())
                    .collect(),
            );
        }
    }
    layouts
}

impl FolderWrite {
    pub fn op(&self) -> &'static str {
        match self {
            Self::Register(_) => "register",
            Self::Attach(_) => "attach_root",
            Self::Add(_) => "add_root",
            Self::Remove(_) => "remove_root",
            Self::Approve { project: true, .. } => "approve_project",
            Self::Approve { project: false, .. } => "approve_root",
            // Same journal write as `approve_root`; the method name differs
            // for admission and discovery, but the approval record is identical.
            Self::ApproveChecked { .. } => "approve_root",
            Self::ApproveProjects(_) => APPROVE_PROJECTS,
        }
    }

    pub fn request_key(&self) -> Option<&str> {
        match self {
            Self::Register(req) => req.request_key.as_deref(),
            Self::Attach(req) => req.request_key.as_deref(),
            Self::ApproveProjects(req) => req.request_key.as_deref(),
            _ => None,
        }
    }

    pub fn label(&self) -> Option<&str> {
        match self {
            Self::Register(req) => req.label.as_deref(),
            Self::Attach(req) => req.label.as_deref(),
            Self::Add(req) => req.label.as_deref(),
            Self::Remove(_)
            | Self::Approve { .. }
            | Self::ApproveChecked { .. }
            | Self::ApproveProjects(_) => None,
        }
    }

    fn actor(&self) -> &str {
        match self {
            Self::Register(req) => req.actor.as_deref(),
            Self::Attach(req) => req.actor.as_deref(),
            Self::Add(req) => req.actor.as_deref(),
            Self::Remove(req) => req.actor.as_deref(),
            Self::Approve { actor, .. } => Some(actor.as_str()),
            Self::ApproveChecked { .. } => Some("operator"),
            Self::ApproveProjects(req) => Some(req.actor.as_deref().unwrap_or("operator")),
        }
        .unwrap_or("module")
    }

    fn normalize(&mut self) -> Result<(), RegistryError> {
        match self {
            Self::Register(req) => req.normalize()?,
            Self::Add(req) => req.root = canonical(&req.root)?,
            Self::Remove(req) => req.root = crate::canonical_query_path(Path::new(&req.root))?.0,
            // attach_match retains its disabled-log refusal before path checks.
            Self::Attach(_)
            | Self::Approve { .. }
            | Self::ApproveChecked { .. }
            | Self::ApproveProjects(_) => {}
        }
        Ok(())
    }

    fn roots(
        &self,
        store: &RegistryStore,
        conn: &Connection,
    ) -> Result<Vec<String>, RegistryError> {
        match self {
            Self::Register(req) => Ok(req.roots.clone()),
            Self::Add(req) => Ok(vec![req.root.clone()]),
            Self::Remove(req) => Ok(vec![req.root.clone()]),
            Self::Attach(req) => Ok(vec![crate::root_keys::attach_match(conn, req)?.root]),
            Self::Approve {
                project: false,
                path,
                ..
            }
            | Self::ApproveChecked { path, .. } => {
                Ok(vec![crate::canonical_query_path(Path::new(path))?.0])
            }
            Self::Approve {
                project: true,
                path,
                ..
            } => Ok(approval_project(store, conn, path)?.1),
            Self::ApproveProjects(_) => unreachable!("batch resolves one target per project"),
        }
    }

    fn run_in(
        &self,
        writer: &JournalWriter<'_>,
        tx: &Transaction<'_>,
        roots: &[RootSnapshot],
        now: i64,
    ) -> Result<Action, RegistryError> {
        match self {
            Self::Register(req) => writer.register_in(tx, req, now, None),
            Self::Add(req) => writer.add_root_in(tx, req, now),
            Self::Remove(req) => writer.remove_root_in(tx, req, now),
            Self::Attach(req) => {
                let mut req = req.clone();
                req.path.clone_from(&roots[0].root);
                writer.attach_root_in(tx, &req, now, false)
            }
            Self::Approve { .. } | Self::ApproveChecked { .. } => {
                let op = self.op();
                let bindings = roots
                    .iter()
                    .map(|root| root.bound(op, writer.is_foreign()))
                    .collect::<Result<Vec<_>, _>>()?;
                let mut results = Vec::new();
                let mut last = None;
                for (root, bound) in roots.iter().zip(&bindings) {
                    let written = self.approve_bound_root(writer, tx, root, bound, now)?;
                    results.push(json!({"root":root.root,"registrationEpoch":bound.epoch,"noop":written.is_none()}));
                    if written.is_some() {
                        last = written;
                    }
                }
                let project_id = &bindings[0].project_id;
                let value = if matches!(self, Self::Approve { project: true, .. }) {
                    json!({"projectId":project_id,"roots":results})
                } else {
                    json!({"canonicalRoot":roots[0].root,"registrationEpoch":bindings[0].epoch})
                };
                let (seq, payload) =
                    last.map_or((None, Value::Null), |(seq, payload)| (Some(seq), payload));
                Ok(Action {
                    changed: seq.is_some(),
                    seq,
                    value,
                    payload,
                })
            }
            Self::ApproveProjects(_) => unreachable!("batch uses commit_batch"),
        }
    }

    fn approve_bound_root(
        &self,
        writer: &JournalWriter<'_>,
        tx: &Transaction<'_>,
        root: &RootSnapshot,
        bound: &BindingRow,
        now: i64,
    ) -> Result<Option<(i64, Value)>, RegistryError> {
        binding::approve_in(
            tx,
            &root.root,
            &bound.epoch,
            self.actor(),
            writer.principal,
            now,
        )
    }

    fn target(
        &self,
        conn: &Connection,
        roots: Vec<String>,
        action: &Action,
    ) -> Result<Target, RegistryError> {
        let project = if matches!(
            self,
            Self::Approve { project: false, .. } | Self::ApproveChecked { .. }
        ) {
            binding::active_binding(conn, &roots[0])?
                .expect("approved binding")
                .project_id
        } else {
            action.value["projectId"]
                .as_str()
                .expect("project write returns projectId")
                .into()
        };
        let parents = match self {
            Self::Register(req) => req.derived_root_parents.clone(),
            _ => Vec::new(),
        };
        Target::read(conn, project, roots, parents)
    }

    pub fn precheck(
        &self,
        store: &RegistryStore,
        now: i64,
    ) -> Result<FolderPrecheck, RegistryError> {
        self.precheck_with_suffix(store, now, "")
    }

    pub fn precheck_project_folder_job(
        &self,
        store: &RegistryStore,
        now: i64,
        job: crate::project_folder::Registration,
    ) -> Result<FolderPrecheck, RegistryError> {
        store.read(|conn| Ok(job.check(conn)))??;
        match self.precheck(store, now)? {
            FolderPrecheck::Ready(mut plan) => {
                if !matches!(&plan.checked, CheckedFolders::Single(single) if single.roots.iter().all(|root| root.checkout.can_approve()))
                {
                    return Err(domain(
                        "root_not_bound",
                        "the new checkout cannot be bound and approved",
                    ));
                }
                plan.job = Some(job);
                Ok(FolderPrecheck::Ready(plan))
            }
            cached => Ok(cached),
        }
    }

    pub fn precheck_with_suffix(
        &self,
        store: &RegistryStore,
        now: i64,
        summary_suffix: &str,
    ) -> Result<FolderPrecheck, RegistryError> {
        self.precheck_with_home(store, now, summary_suffix, prompt::home_paths)
    }

    fn register_workspace(
        &self,
        conn: &Connection,
    ) -> rusqlite::Result<Option<crate::project_unplace::AssignmentWorkspace>> {
        match self {
            Self::Register(req) => req
                .workspace_id
                .as_deref()
                .map(|id| crate::project_unplace::AssignmentWorkspace::read(conn, id, None))
                .transpose(),
            _ => Ok(None),
        }
    }

    fn precheck_with_home(
        &self,
        store: &RegistryStore,
        now: i64,
        summary_suffix: &str,
        lookup_home: impl FnOnce() -> Vec<PathBuf>,
    ) -> Result<FolderPrecheck, RegistryError> {
        if let Some(body) = store.shared_request_cache(self.op(), self.request_key())? {
            return Ok(FolderPrecheck::Cached(body));
        }
        if let Self::ApproveProjects(req) = self {
            return req.precheck(store, summary_suffix);
        }
        let mut request = self.clone();
        request.normalize()?;
        let mut copy = store.read(|conn| {
            crate::read_connection::copy_snapshot_of(
                conn,
                crate::read_connection::WRITE_PRECHECK_TABLES,
            )
        })?;
        let tx = copy.transaction()?;
        let workspace = if summary_suffix.is_empty() {
            None
        } else {
            request.register_workspace(&tx)?
        };
        let paths = request.roots(store, &tx)?;
        let roots = read_roots(&tx, &paths)?;
        if let Self::ApproveChecked {
            expected_registration_epoch,
            ..
        } = &request
        {
            let current = roots
                .first()
                .and_then(|root| root.binding.as_ref().map(|bound| bound.epoch.clone()));
            if current.as_deref() != Some(expected_registration_epoch.as_str()) {
                return Err(crate::RegistryError::Domain {
                    code: "operator_approval_stale".to_string(),
                    message: "the root's registration epoch does not match the request".into(),
                    detail: Some(json!({
                        "expected": expected_registration_epoch,
                        "current": current,
                    })),
                });
            }
        }
        let placement = RefCell::new(None);
        let mut writer = store.with_principal("direct");
        writer.probe = Some(&placement);
        let action = request.run_in(&writer, &tx, &roots, now)?;
        let writes_rootless_project = matches!(request, Self::Register(_))
            && action.changed
            && action.value["rootless"] == true;
        let target = request.target(&tx, paths, &action)?;
        let parent_files = target
            .parents
            .iter()
            .map(|path| parent_file(path))
            .collect::<Result<_, _>>()?;
        tx.rollback()?;
        let project_before = project_state(&copy, &target.project)?;
        let placement = placement.into_inner();
        let approval = roots
            .iter()
            .any(|root| root.checkout.can_approve() && root.identity_failure().is_none());
        let action = match (&request, approval) {
            (Self::Register(_), true) => "Register and approve",
            (Self::Register(_), false) => "Register",
            (Self::Add(_), true) => "Add and approve for",
            (Self::Add(_), false) => "Add to",
            (Self::Remove(_), _) => "Remove from",
            (Self::Attach(_), true) => "Attach and approve for",
            (Self::Attach(_), false) => "Attach to",
            (Self::Approve { .. } | Self::ApproveChecked { .. }, _) => "Approve for",
            (Self::ApproveProjects(_), _) => unreachable!("batch has its own summary"),
        };
        let mut prefix = format!(
            "{action} project {}",
            crate::prompt_text::quote_debug(&target.name)
        );
        if let Some(workspace) = &workspace {
            prefix.push_str(&format!(" in {}", workspace.label()));
        }
        let mut suffix = placement
            .as_ref()
            .map_or_else(String::new, |plan| format!("; {}", plan.summary));
        suffix.push_str(summary_suffix);
        let summary = prompt::fit_with_home(
            &prefix,
            &suffix,
            &folder_layouts(&target.roots, &target.parents),
            lookup_home,
        )
        .ok_or_else(|| {
            domain(
                "operator_summary_too_long",
                "project and folders do not fit in one presence prompt",
            )
        })?;
        Ok(FolderPrecheck::Ready(Box::new(FolderPlan {
            job: None,
            summary: Some(summary),
            checked: CheckedFolders::Single(Box::new(SinglePlan {
                target,
                project_before,
                roots,
                parent_files,
                placement,
                workspace,
                writes_rootless_project,
            })),
        })))
    }

    pub fn commit(
        &self,
        writer: &JournalWriter<'_>,
        plan: &FolderPlan,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        let job = &plan.job;
        let plan = match (&plan.checked, self) {
            (CheckedFolders::Batch(projects), Self::ApproveProjects(req)) => {
                return self.commit_batch(writer, req, projects, now);
            }
            (CheckedFolders::Single(_), Self::ApproveProjects(_)) => return Err(stale()),
            (CheckedFolders::Single(plan), _) => plan,
            _ => return Err(stale()),
        };
        let mut request = self.clone();
        request.normalize().map_err(stale_on_domain)?;
        let op = request.op();
        let approval = matches!(request, Self::Approve { .. } | Self::ApproveChecked { .. })
            .then(|| writer.is_foreign());
        if approval.is_some() {
            for root in &plan.roots {
                root.upgrade(writer)?;
            }
        }
        let body = writer.mutation(op, request.request_key(), |tx| {
            if let Some(job) = job {
                job.check(tx)?;
            }
            if plan.workspace.is_some() && request.register_workspace(tx)? != plan.workspace {
                return Err(stale());
            }
            let paths = request.roots(writer, tx).map_err(stale_on_domain)?;
            let roots = revalidate_roots(
                tx,
                &paths,
                &plan.target,
                &plan.project_before,
                &plan.roots,
                approval,
            )?;
            let placement = RefCell::new(None);
            let mut check = writer.store.with_principal(writer.principal);
            check.probe = Some(&placement);
            let mut action = request
                .run_in(&check, tx, &roots, now)
                .map_err(stale_on_domain)?;
            if request.target(tx, paths, &action)? != plan.target
                || *placement.borrow() != plan.placement
                || !plan
                    .target
                    .parents
                    .iter()
                    .map(|path| parent_file(path).ok())
                    .eq(plan.parent_files.iter().cloned().map(Some))
            {
                return Err(stale());
            }
            if !matches!(
                request,
                Self::Approve { .. } | Self::ApproveChecked { .. } | Self::Remove(_)
            ) {
                let operation_changed = action.changed;
                approve_registered(
                    writer,
                    tx,
                    &mut action,
                    roots.iter().map(|r| (r.root.as_str(), &r.checkout)),
                    request.actor(),
                    now,
                )?;
                if job.is_some()
                    && !action.value["folderApprovals"]
                        .as_array()
                        .is_some_and(|approvals| {
                            approvals.len() == 1 && approvals[0]["state"] == "approved"
                        })
                {
                    return Err(domain(
                        "root_not_bound",
                        "the new checkout could not be approved",
                    ));
                }
                if !operation_changed && action.changed {
                    if let Some(key) = request.request_key() {
                        // The approvals have their own replay rows. This row
                        // caches the compound reply without replaying a project edit.
                        let payload = json!({"folder_approval_only":true});
                        action.seq = Some(crate::mutations::append(
                            tx,
                            op,
                            &payload,
                            request.actor(),
                            Some(key),
                            now,
                            writer.principal,
                        )?);
                        action.payload = payload;
                    }
                }
            }
            Ok(action)
        })?;
        if op == "approve_project" {
            let response: Value = serde_json::from_slice(&body)
                .map_err(|e| domain("encode_failed", e.to_string()))?;
            return wire_value(
                json!({"projectId":response["result"]["projectId"],"roots":response["result"]["roots"]}),
            );
        }
        Ok(body)
    }

    fn commit_batch(
        &self,
        writer: &JournalWriter<'_>,
        req: &ApproveProjectsRequest,
        checked: &[ProjectSnapshot],
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        let exact_ids = writer.is_foreign();
        for root in checked.iter().flat_map(|project| &project.roots) {
            root.upgrade(writer)?;
        }
        writer.mutation(self.op(), self.request_key(), |tx| {
            let targets = req.resolve(writer, tx).map_err(stale_on_domain)?;
            if targets.len() != checked.len() {
                return Err(stale());
            }
            let mut projects = Vec::new();
            for ((project, paths), old) in targets.into_iter().zip(checked) {
                let roots = revalidate_roots(
                    tx,
                    &paths,
                    &old.target,
                    &old.before,
                    &old.roots,
                    Some(exact_ids),
                )?;
                let target = Target::read(tx, project, paths, Vec::new())?;
                if target != old.target {
                    return Err(stale());
                }
                projects.push(ProjectSnapshot {
                    target,
                    before: old.before.clone(),
                    roots,
                });
            }
            req.check_expected(&projects, exact_ids)
                .map_err(stale_on_domain)?;

            let mut approved = Vec::new();
            let mut already_approved = Vec::new();
            for project in projects {
                let mut written = Vec::new();
                for root in project.roots.iter().filter(|r| r.approved.is_none()) {
                    let bound = root.bound(self.op(), exact_ids).map_err(stale_on_domain)?;
                    self.approve_bound_root(writer, tx, root, bound, now)?;
                    written.push(&root.root);
                }
                let mut entry =
                    json!({"projectId":project.target.project,"name":project.target.name});
                if written.is_empty() {
                    already_approved.push(entry);
                } else {
                    entry["roots"] = json!(written);
                    approved.push(entry);
                }
            }
            let payload = json!({"approved":approved});
            // The root events carry the approvals for replay. This last event
            // holds the batch reply and request key without keying any one root.
            let seq = if approved.is_empty() {
                None
            } else {
                Some(append(
                    tx,
                    self.op(),
                    &payload,
                    self.actor(),
                    self.request_key(),
                    now,
                    writer.principal,
                )?)
            };
            Ok(Action {
                changed: seq.is_some(),
                seq,
                value: json!({"approved":approved,"alreadyApproved":already_approved}),
                payload,
            })
        })
    }
}

impl ApproveProjectsRequest {
    pub fn canonical_roots(&self) -> &[String] {
        &self.canonical_roots
    }

    fn resolve(
        &self,
        store: &RegistryStore,
        conn: &Connection,
    ) -> Result<Vec<(String, Vec<String>)>, RegistryError> {
        let mut ids = BTreeSet::new();
        let mut projects = Vec::new();
        for path in &self.canonical_roots {
            let (project, roots) = approval_project(store, conn, path)?;
            if ids.insert(project.clone()) {
                if ids.len() > 100 {
                    return Err(domain(
                        "invalid_params",
                        "approve at most 100 projects at once",
                    ));
                }
                projects.push((project, roots));
            }
        }
        Ok(projects)
    }

    fn check_expected(
        &self,
        projects: &[ProjectSnapshot],
        exact_ids: bool,
    ) -> Result<(), RegistryError> {
        let mut pending = BTreeSet::new();
        let mut refused = Vec::new();
        let mut detail = None;
        for project in projects {
            for root in &project.roots {
                if let Some(failure) = root.identity_failure() {
                    detail.get_or_insert_with(|| failure.detail(&root.root));
                    refused.push(format!(
                        "{} is unverifiable: {}",
                        quote_folder(&root.root),
                        failure.message,
                    ));
                } else if root.bound(APPROVE_PROJECTS, exact_ids).is_err() {
                    let reason = if root.binding.is_some() {
                        "replaced"
                    } else {
                        "unbound"
                    };
                    refused.push(format!("{} is {reason}", quote_folder(&root.root)));
                } else if root.approved.is_none() {
                    pending.insert(ProjectFolder {
                        project_id: project.target.project.clone(),
                        root: root.root.clone(),
                    });
                }
            }
        }
        if !refused.is_empty() {
            return Err(RegistryError::Domain {
                code: "root_not_bound".into(),
                message: format!("nothing is approved: {}", refused.join("; ")),
                detail,
            });
        }
        if pending != self.expected {
            return Err(domain(
                "operator_approval_stale",
                "the project folders awaiting approval changed; preview the batch again",
            ));
        }
        Ok(())
    }

    fn precheck(
        &self,
        store: &RegistryStore,
        summary_suffix: &str,
    ) -> Result<FolderPrecheck, RegistryError> {
        // The batch only reads, so it reads one committed snapshot in place
        // rather than copying the store first.
        let projects = store.read(|conn| {
            Ok(self.resolve(store, conn).and_then(|targets| {
                targets
                    .into_iter()
                    .map(|(project, paths)| {
                        let before = project_state(conn, &project)?;
                        let roots = read_roots(conn, &paths)?;
                        let target = Target::read(conn, project, paths, Vec::new())?;
                        Ok(ProjectSnapshot {
                            target,
                            before,
                            roots,
                        })
                    })
                    .collect::<Result<Vec<_>, RegistryError>>()
            }))
        })??;
        self.check_expected(&projects, store.is_foreign())?;
        let summary = (!self.expected.is_empty()).then(|| {
            let listed_in = if summary_suffix.is_empty() {
                "the terminal"
            } else {
                "the app"
            };
            format!(
                "Approve {} project folders listed in {listed_in}{summary_suffix}",
                self.expected.len()
            )
        });
        if summary
            .as_ref()
            .is_some_and(|s| s.chars().count() > crate::agent::OPERATOR_SUMMARY_LIMIT)
        {
            return Err(domain(
                "operator_summary_too_long",
                "project folder batch does not fit in one presence prompt",
            ));
        }
        Ok(FolderPrecheck::Ready(Box::new(FolderPlan {
            job: None,
            summary,
            checked: CheckedFolders::Batch(projects),
        })))
    }
}

impl RegistryStore {
    /// Find candidate folders for a permission probe without inspecting the filesystem.
    /// Approval still resolves the checkout and validates the target independently.
    pub fn project_roots_for_folder_access(
        &self,
        paths: &[String],
    ) -> Result<Vec<String>, RegistryError> {
        self.read(|conn| {
            let mut owner = conn.prepare(
                "SELECT project_id FROM project_root WHERE canonical_root = ?1",
            )?;
            let mut roots = conn.prepare(
                "SELECT canonical_root FROM project_root WHERE project_id = ?1 ORDER BY canonical_root",
            )?;
            let mut seen = BTreeSet::new();
            let mut paths_to_probe = Vec::new();
            for path in paths {
                let path = crate::lexical_path(Path::new(path));
                for dir in path.ancestors().filter_map(Path::to_str) {
                    if let Some(id) = owner.query_row([dir], |row| row.get::<_, String>(0)).optional()? {
                        if seen.insert(id.clone()) {
                            for root in roots.query_map([id], |row| row.get(0))? {
                                paths_to_probe.push(root?);
                            }
                        }
                        break;
                    }
                }
            }
            Ok(paths_to_probe)
        })
    }
}

pub(crate) fn approve_registered<'a>(
    writer: &JournalWriter<'_>,
    tx: &Transaction<'_>,
    action: &mut Action,
    roots: impl IntoIterator<Item = (&'a str, &'a Checkout)>,
    actor: &str,
    now: i64,
) -> Result<(), RegistryError> {
    let project = action.value["projectId"]
        .as_str()
        .expect("registration returns projectId");
    let mut outcomes = Vec::new();
    let mut hub_approvals = Vec::new();
    for (root, approved) in roots {
        if !approved.matches(&Checkout::read(root)) {
            return Err(stale());
        }
        let before = binding::active_binding(tx, root)?;
        let approved_before = approval_sequence(tx, before.as_ref())?;
        let prepared = if approved.folder.is_some()
            && before.as_ref().is_some_and(|bound| bound.folder.is_none())
        {
            Err(binding::IdentityFailure::git_became_plain().message)
        } else {
            match &approved.reason {
                Some(reason) => Err(reason.clone()),
                None => match writer.prepare_hub_binding(root) {
                    Ok(prepared) => Ok(prepared),
                    Err(RegistryError::Domain { code, message, .. })
                        if code == "root_identity_unverifiable" =>
                    {
                        Err(message)
                    }
                    Err(error) => return Err(error),
                },
            }
        };
        let prepared = match prepared {
            Ok(binding) => {
                if !binding.still_present() || !approved.matches(&Checkout::read(root)) {
                    return Err(stale());
                }
                binding.write_at(tx, project, actor, writer.principal, now)?;
                let bound = binding::active_binding(tx, root)?.expect("binding was written");
                if let Some((seq, payload)) =
                    binding::approve_in(tx, root, &bound.epoch, actor, writer.principal, now)?
                {
                    if !action.changed {
                        action.changed = true;
                        action.seq = Some(seq);
                        action.payload = payload;
                    }
                }
                outcomes.push(json!({"root":root,"state":"approved"}));
                Some(binding)
            }
            Err(reason) => {
                outcomes.push(json!({"root":root,"state":"unapproved","reason":reason}));
                None
            }
        };
        hub_approvals.push(PendingFolder {
            root: root.into(),
            checkout: approved.clone(),
            before,
            approved_before,
            prepared,
        });
    }
    crate::pending::stage_folder_approvals(HubFolderApprovals {
        folders: hub_approvals,
        actor: actor.into(),
        principal: writer.principal.into(),
    });
    action.value["folderApprovals"] = json!(outcomes);
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PendingFolder {
    root: String,
    checkout: Checkout,
    before: Option<BindingRow>,
    approved_before: Option<i64>,
    prepared: Option<PreparedBinding>,
}

fn approval_sequence(
    conn: &Connection,
    previous: Option<&BindingRow>,
) -> Result<Option<i64>, RegistryError> {
    match previous {
        Some(bound) => Ok(binding::approval_for(conn, &bound.epoch)?.journal_seq),
        None => Ok(None),
    }
}

/// Saved on this machine until the shared project write lands in the log.
/// Checkout identities and approval never travel to other machines.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HubFolderApprovals {
    folders: Vec<PendingFolder>,
    actor: String,
    principal: String,
}

impl HubFolderApprovals {
    pub(crate) fn apply(
        &self,
        tx: &Transaction<'_>,
        project: &str,
        now: i64,
        seq: &mut i64,
    ) -> Result<(), RegistryError> {
        for folder in &self.folders {
            let current = binding::active_binding(tx, &folder.root)?;
            if !folder.checkout.matches(&Checkout::read(&folder.root))
                || current != folder.before
                || approval_sequence(tx, current.as_ref())? != folder.approved_before
                || folder
                    .prepared
                    .as_ref()
                    .is_some_and(|binding| !binding.still_present())
            {
                return Err(stale());
            }
        }
        for folder in &self.folders {
            let Some(binding) = &folder.prepared else {
                continue;
            };
            if let Some((bound, _)) =
                binding.write_at(tx, project, &self.actor, &self.principal, now)?
            {
                *seq = bound;
            }
            let bound = binding::active_binding(tx, &folder.root)?.expect("binding was written");
            if let Some((approved, _)) = crate::binding::approve_in(
                tx,
                &folder.root,
                &bound.epoch,
                &self.actor,
                &self.principal,
                now,
            )? {
                *seq = approved;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hub_store::{HubAttemptSend, HubAttemptWrite};
    use crate::mutations::tests::{code, Fixture};
    use crate::remote_apply::RemoteEntry;
    use crate::{HubContinuation, HubRoots};
    use std::rc::Rc;

    #[test]
    fn binding_reports_timed_out_only_when_the_folder_read_expires() {
        let f = Fixture::new("folder-timed-out");
        let readable = f.dir("readable");
        let unreadable = f.dir("unreadable");
        f.store
            .register(RegisterRequest {
                project_id: Some("pj-folders".into()),
                name: "Folders".into(),
                roots: vec![readable.clone(), unreadable.clone()],
                ..Default::default()
            })
            .unwrap();
        f.store.bind_root(&readable, "test").unwrap();
        std::fs::remove_dir(&unreadable).unwrap();
        std::fs::write(&unreadable, b"not a folder").unwrap();

        let project = FolderWrite::Approve {
            path: readable.clone(),
            actor: "test".into(),
            project: true,
        };
        let batch = FolderWrite::ApproveProjects(ApproveProjectsRequest {
            canonical_roots: vec![readable.clone()],
            expected: BTreeSet::new(),
            request_key: None,
            actor: None,
        });
        let check = |expected_timeout| {
            let listing = serde_json::to_value(f.store.enumerate(None).unwrap()).unwrap();
            let resolved = serde_json::to_value(f.store.resolve(&readable).unwrap()).unwrap();
            for records in [
                &listing["projects"][0]["rootRecords"],
                &resolved["rootRecords"],
            ] {
                let record = records
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|record| record["root"] == unreadable)
                    .unwrap();
                assert_eq!(record["identity"], "unverifiable");
                assert_eq!(record.get("timedOut"), expected_timeout);
            }
            for request in [&project, &batch] {
                let Err(RegistryError::Domain {
                    code,
                    detail: Some(detail),
                    ..
                }) = request.precheck(&f.store, 1)
                else {
                    panic!("approval should refuse an unreadable root");
                };
                assert_eq!(code, "root_not_bound");
                assert_eq!(detail["reason"], "folder_unreadable");
                assert_eq!(detail["root"], unreadable);
                assert_eq!(detail.get("timed_out"), expected_timeout);
            }
        };

        check(None);
        let (release, stalled) = std::sync::mpsc::channel::<()>();
        RegistryStore::before_root_read(unreadable.clone(), move || {
            let _ = stalled.recv();
        });
        check(Some(&json!(true)));
        let Err(RegistryError::Domain {
            code,
            detail: Some(detail),
            ..
        }) = f.store.resolve(&unreadable)
        else {
            panic!("resolving the stalled folder itself should fail");
        };
        assert_eq!(code, "root_identity_unverifiable");
        assert_eq!(
            detail,
            json!({"reason":"folder_unreadable", "root":unreadable, "timed_out":true})
        );
        release.send(()).unwrap();
    }

    #[test]
    fn folder_approval_accepts_an_in_place_git_upgrade_after_precheck() {
        for project in [false, true] {
            let f = Fixture::new("plain-git-approval");
            let root = f.dir("plain");
            crate::mutations::tests::register(&f, "pj-plain", root.clone());
            f.store.bind_root(&root, "test").unwrap();
            let bound = f
                .store
                .read(|conn| binding::active_binding(conn, &root))
                .unwrap()
                .unwrap();
            assert!(std::process::Command::new("git")
                .args(["init", "-q", &root])
                .status()
                .unwrap()
                .success());
            let request = FolderWrite::Approve {
                path: root.clone(),
                actor: "test".into(),
                project,
            };
            let before = f.store.generation().unwrap();
            let FolderPrecheck::Ready(plan) = request.precheck(&f.store, 1).unwrap() else {
                panic!("a folder awaiting approval needs confirmation");
            };
            let token = Path::new(&root).join(".git/cortexkit-root-incarnation");
            assert!(!token.exists());
            assert_eq!(f.store.generation().unwrap(), before);
            if project {
                // Cover both an upgrade by maintenance during confirmation and
                // the synchronous upgrade when committing an approval.
                f.store.upgrade_plain_root_to_git(&root, None).unwrap();
            }
            request
                .commit(&f.store.with_principal("direct"), &plan, 2)
                .unwrap();
            assert_eq!(
                std::fs::read_to_string(token).unwrap().trim(),
                bound.incarnation
            );
            let after = f
                .store
                .read(|conn| binding::active_binding(conn, &root))
                .unwrap()
                .unwrap();
            assert_eq!(
                after,
                BindingRow {
                    folder: None,
                    ..bound
                }
            );
            assert_eq!(
                f.store
                    .trust(&root)
                    .unwrap()
                    .root_fields
                    .unwrap()
                    .root_records[0]
                    .approval
                    .state,
                "approved"
            );
        }
    }

    #[test]
    fn folder_presence_prompt_preserves_windows_separators_and_escapes_controls() {
        assert_eq!(
            folder_summary(r#"Register project "P": "#, r"C:\Users\a\repo", "").as_deref(),
            Some(r#"Register project "P": "C:\Users\a\repo""#)
        );
        assert_eq!(
            quote_folder("\\\\fileserver\\share\\a\u{2028}\u{2029}\u{202e}\n\\repo"),
            r#""\\fileserver\share\a\u{2028}\u{2029}\u{202e}\u{a}\repo""#,
        );
        assert_eq!(quote_folder("a\"b\nc"), r#""a\"b\u{a}c""#);
    }

    #[test]
    fn folder_presence_prompt_marks_component_edge_spaces() {
        let cases = [
            ("/fixture/trailing /repo", r#""/fixture/trailing␠/repo""#),
            ("/fixture/ leading/repo", r#""/fixture/␠leading/repo""#),
            ("/fixture/ both /repo", r#""/fixture/␠both␠/repo""#),
            ("/fixture/   /repo", r#""/fixture/␠␠␠/repo""#),
            ("/fixture/ \t /repo", r#""/fixture/␠\u{9}␠/repo""#),
            (
                "/fixture/interior space/repo",
                r#""/fixture/interior space/repo""#,
            ),
            (
                r"C:\fixture\trailing \ leading\ both \   \interior space\repo",
                r#""C:\fixture\trailing␠\␠leading\␠both␠\␠␠␠\interior space\repo""#,
            ),
        ];
        for (path, expected) in cases {
            assert_eq!(quote_folder(path), expected, "raw path: {path:?}");
        }
    }

    #[test]
    fn folder_presence_prompt_leaves_registration_name_spaces_unchanged() {
        assert_eq!(
            registration_summary("Remove project ", " leading and trailing ", None, ""),
            Some(r#"Remove project " leading and trailing ""#.into())
        );
    }

    #[test]
    fn folder_presence_prompt_marks_edge_spaces_before_elision() {
        let path = format!("/fixture/{}/Projects/long-name ", "d".repeat(150));
        let shortened = r#""/fixture/…/Projects/long-name␠" (path a02983)"#;
        let prefix = "x".repeat(crate::agent::OPERATOR_SUMMARY_LIMIT - shortened.chars().count());
        assert_eq!(
            folder_summary(&prefix, &path, ""),
            Some(format!("{prefix}{shortened}"))
        );
    }

    #[test]
    fn folder_presence_prompt_elides_windows_path_at_character_limit() {
        let path = format!(r"C:\Users\{}\Projects\long-name", "d".repeat(150));
        let shortened = r#""C:\…\Projects\long-name" (path 90a4aa)"#;
        let prefix = "x".repeat(crate::agent::OPERATOR_SUMMARY_LIMIT - shortened.chars().count());
        assert_eq!(
            folder_summary(&prefix, &path, ""),
            Some(format!("{prefix}{shortened}"))
        );
    }

    #[test]
    fn folder_presence_prompt_keeps_grouped_roots_and_worker_container() {
        let common = format!("/first/{}/Projects", "d".repeat(180));
        let roots = [format!("{common}/one"), format!("{common}/two")];
        let parents = [format!("/first/{}/Containers/worker", "d".repeat(180))];
        let suffix = format!("; Place in domain {}", "domain".repeat(5));
        let summary = prompt::fit(
            r#"Register project "P""#,
            &suffix,
            &folder_layouts(&roots, &parents),
        )
        .unwrap();
        assert_eq!(
            summary,
            format!(
                r#"Register project "P": "one", "two" in "/first/dddddddddd…dddddddddd/Projects" (path a8d55d) (worker container "/first/…/worker" (path 44f8ab)){suffix}"#
            )
        );
    }

    #[test]
    fn folder_presence_shortens_a_leaf_that_cannot_fit_whole() {
        let f = Fixture::new("presence-name");
        let root = f.dir(&"x".repeat(crate::agent::OPERATOR_SUMMARY_LIMIT));
        let request = FolderWrite::Register(RegisterRequest {
            project_id: Some("pj-P".into()),
            name: "Project".into(),
            roots: vec![root],
            ..Default::default()
        });
        let FolderPrecheck::Ready(plan) = request.precheck(&f.store, 70).unwrap() else {
            panic!("expected a prompt");
        };
        assert!(plan
            .summary()
            .unwrap()
            .contains("xxxxxxxxxx…xxxxxxxxxx\" (path "));
    }

    #[test]
    fn prompt_text_folder_approval_escapes_registration_name() {
        let f = Fixture::new("presence-register-name");
        let root = f.dir("repo");
        let root_display = quote_folder(&root);
        crate::prompt_text::fixtures::assert_prompt(
            &format!(r#"Register and approve project "Sample Name": {root_display}"#),
            |name| {
                let request = FolderWrite::Register(RegisterRequest {
                    project_id: Some("pj-P".into()),
                    name: name.into(),
                    roots: vec![root.clone()],
                    ..Default::default()
                });
                let FolderPrecheck::Ready(plan) = request.precheck(&f.store, 70).unwrap() else {
                    panic!("expected a prompt")
                };
                plan.summary().unwrap().to_owned()
            },
        );
    }

    #[test]
    fn folder_presence_registers_long_home_path() {
        let f = Fixture::new("presence-home");
        let home = f.dir("home");
        let leaf = "long-name";
        let padding = 150_usize
            .saturating_sub(home.chars().count() + 2 + leaf.len())
            .max(1);
        let root = f.dir(&format!("home/{}/{leaf}", "d".repeat(padding)));
        let request = FolderWrite::Register(RegisterRequest {
            project_id: Some("pj-P".into()),
            name: "Register a long project folder".into(),
            roots: vec![root.clone()],
            ..Default::default()
        });
        let FolderPrecheck::Ready(plan) = request
            .precheck_with_home(&f.store, 70, "", || vec![PathBuf::from(home)])
            .unwrap()
        else {
            panic!("expected a prompt");
        };
        let summary = plan.summary().unwrap();
        assert!(summary.chars().count() <= crate::agent::OPERATOR_SUMMARY_LIMIT);
        assert!(
            summary.contains("\"~") && summary.ends_with("long-name\""),
            "{summary}"
        );
        request
            .commit(&f.store.with_principal("direct"), &plan, 70)
            .unwrap();
        assert_eq!(f.store.root_count("pj-P").unwrap(), 1);
        let journal = f.store.journal_tail(0, 10).unwrap();
        let entry = journal
            .entries
            .iter()
            .find(|row| row.op == "register")
            .unwrap();
        let registration: Value = serde_json::from_str(&entry.payload_json).unwrap();
        assert_eq!(registration["request"]["roots"], json!([root]));
    }

    #[test]
    fn folder_presence_hub_projects_share_identity_but_keep_approval_local() {
        let local = Fixture::new("folder-hub-local");
        let follower = Fixture::new("folder-hub-follower");
        let author = "ab".repeat(16);
        for f in [&local, &follower] {
            f.store
                .apply_entry("identity_log.enable", "{}", "fixture", None, |tx| {
                    tx.execute(
                        "UPDATE identity_log_state SET state='enabled',hub_log_base=0 WHERE id=1",
                        [],
                    )?;
                    tx.execute("INSERT INTO self_identity VALUES(1,?1,1)", [&author])?;
                    Ok(())
                })
                .unwrap();
        }
        let root = local.dir("repo");
        let git = Path::new(&root).join(".git");
        std::fs::create_dir(&git).unwrap();
        std::fs::write(
            git.join("config"),
            "[remote \"origin\"]\nurl = https://github.com/test/presence.git\n",
        )
        .unwrap();
        let request = FolderWrite::Register(RegisterRequest {
            project_id: Some("pj-P".into()),
            name: "Project".into(),
            roots: vec![root.clone()],
            ..Default::default()
        });
        let FolderPrecheck::Ready(plan) = request.precheck(&local.store, 70).unwrap() else {
            panic!("expected a prompt")
        };
        let captured = Rc::new(RefCell::new(None));
        let output = captured.clone();
        let id = "cd".repeat(16);
        let rolled_back = local.store.preview_hub_write_with_approvals(
            id.clone(),
            move |body, reply, approvals| {
                *output.borrow_mut() = Some((body, reply, approvals));
            },
            || request.commit(&local.store.with_principal("direct"), &plan, 70),
        );
        code(rolled_back.unwrap_err(), "hub_write_preview");
        assert_eq!(local.store.root_count("pj-P").unwrap(), 0);
        let (bytes, reply, approvals) = captured.take().unwrap();
        assert!(approvals.is_some());
        let shared = std::str::from_utf8(&bytes).unwrap();
        for local_only in [
            &*root,
            "folderApprovals",
            "incarnation",
            "registrationEpoch",
        ] {
            assert!(
                !shared.contains(local_only),
                "shared entry contains {local_only}"
            );
        }
        let continuation = HubContinuation::prepare_with_approvals(
            &local.store,
            &id,
            70,
            reply,
            Some(HubRoots {
                project: "pj-P".into(),
                roots: vec![root.clone()],
                parents: Vec::new(),
            }),
            None,
            None,
            approvals,
        )
        .unwrap();
        let write = HubAttemptWrite {
            request_key: "register".into(),
            params_digest: "digest".into(),
            key: "ck.fleet.idlog".into(),
            expected: 0,
            value: bytes.clone(),
            step: "fixture".into(),
        };
        let send = HubAttemptSend {
            op_id: id.clone(),
            sent_at_ms: 70,
            process: "fixture".into(),
        };
        assert!(local
            .store
            .persist_hub_attempt_with_local(&write, &send, None, Some(&continuation))
            .unwrap());
        let entry = RemoteEntry {
            position: 1,
            entry_id: id,
            author,
            signer: "fixture".into(),
            key_id: "fixture".into(),
            envelope_version: 1,
            kind: "change".into(),
            entry: bytes,
        };
        local
            .store
            .apply_hub_remote_entry(&entry, 0, b"fixture")
            .unwrap();
        follower
            .store
            .apply_hub_remote_entry(&entry, 0, b"fixture")
            .unwrap();
        assert_eq!(follower.store.root_count("pj-P").unwrap(), 0);
        let state = || {
            local
                .store
                .trust(&root)
                .unwrap()
                .root_fields
                .unwrap()
                .root_records[0]
                .approval
                .state
        };
        assert_eq!(state(), "approved");
        assert!(local.store.verify().unwrap().ok);
        local.store.rebuild().unwrap();
        assert_eq!(state(), "approved");
    }

    #[test]
    fn folder_precheck_copies_no_session_rows() {
        // Enough sessions that copying them is the bulk of a full store copy.
        const SESSIONS: i64 = 20_000;
        let f = Fixture::new("precheck-sessions");
        let first = f.dir("first");
        let second = f.dir("second");
        f.store
            .register(RegisterRequest {
                project_id: Some("pj-P".into()),
                name: "Project".into(),
                roots: vec![first.clone()],
                ..Default::default()
            })
            .unwrap();
        f.store
            .db
            .with_conn_fenced(|tx| {
                tx.execute(
                    "INSERT INTO session_binding(ref_kind,ref,agent_id,harness,session_id,project_root,registered_by,registered_at_ms)
                     WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<?1)
                     SELECT 'session','r'||i,'agent','host','s'||i,?2,'host',i FROM n",
                    rusqlite::params![SESSIONS, first],
                )
            })
            .unwrap();
        let copied = || {
            crate::read_connection::COPIED_ROWS.with(|log| std::mem::take(&mut *log.borrow_mut()))
        };
        copied();

        let add = FolderWrite::Add(AddRootRequest {
            project_id: "pj-P".into(),
            root: second.clone(),
            ..Default::default()
        });
        let started = std::time::Instant::now();
        let FolderPrecheck::Ready(plan) = add.precheck(&f.store, 70).unwrap() else {
            panic!("expected a prompt");
        };
        let elapsed = started.elapsed();
        let bytes: i64 = f
            .store
            .read(|conn| {
                conn.query_row(
                    "SELECT page_count*page_size FROM pragma_page_count, pragma_page_size",
                    [],
                    |r| r.get(0),
                )
            })
            .unwrap();
        eprintln!(
            "add_root precheck with {SESSIONS} sessions in a {bytes}-byte store took {elapsed:?}"
        );
        let tables = copied();
        assert!(
            tables
                .iter()
                .any(|(table, rows)| table == "project_root" && *rows == 1),
            "{tables:?}"
        );
        assert!(
            !tables.iter().any(|(table, _)| table.starts_with("session")),
            "{tables:?}"
        );
        add.commit(&f.store.with_principal("direct"), &plan, 70)
            .unwrap();
        assert_eq!(f.store.root_count("pj-P").unwrap(), 2);

        // Removing a root retires its binding, a table the add does not write.
        let remove = FolderWrite::Remove(RemoveRootRequest {
            project_id: "pj-P".into(),
            root: second,
            ..Default::default()
        });
        let FolderPrecheck::Ready(plan) = remove.precheck(&f.store, 80).unwrap() else {
            panic!("expected a prompt");
        };
        let tables = copied();
        assert!(
            !tables.iter().any(|(table, _)| table.starts_with("session")),
            "{tables:?}"
        );
        remove
            .commit(&f.store.with_principal("direct"), &plan, 80)
            .unwrap();
        assert_eq!(f.store.root_count("pj-P").unwrap(), 1);
    }
}
