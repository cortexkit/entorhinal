//! Move a machine's registration without changing the project's shared identity.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::{
    binding::{self, BindingRow, RemoveRootRequest},
    folder_approval::Checkout,
    mutations::{append, canonical, complete_journal_row, domain},
    root_keys::{self, RootKey},
    root_revision::{parse_token, Revision, Snapshot},
    JournalWriter, RegistryError, RegistryStore,
};

pub const OP: &str = "project.relocate_root";

#[cfg(test)]
#[path = "relocate_root_tests.rs"]
mod tests;

pub(crate) const V77_PROJECT_ROOT_REPLACED: &str = "
    CREATE TABLE project_root_replaced (
        canonical_root TEXT NOT NULL REFERENCES project_root(canonical_root) ON DELETE CASCADE,
        ordinal INTEGER NOT NULL,
        replaced_root TEXT NOT NULL,
        PRIMARY KEY (canonical_root, ordinal),
        UNIQUE (canonical_root, replaced_root)
    );
    CREATE TABLE relocate_root_receipt (
        request_key TEXT PRIMARY KEY,
        request_digest TEXT NOT NULL,
        response_json TEXT NOT NULL,
        created_at INTEGER NOT NULL
    );
";

pub(crate) fn is_replaced_predecessor(
    tx: &Transaction<'_>,
    current_root: &str,
    incoming_root: &str,
) -> rusqlite::Result<bool> {
    if current_root.is_empty() || incoming_root.is_empty() || current_root == incoming_root {
        return Ok(false);
    }
    let current = Path::new(current_root);
    let incoming = Path::new(incoming_root);
    let mut stmt = tx.prepare(
        "SELECT canonical_root, replaced_root
         FROM project_root_replaced
         ORDER BY length(canonical_root) DESC, ordinal ASC",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    })?;
    let mut matched_root: Option<String> = None;
    for row in rows {
        let (canonical, replaced) = row?;
        if let Some(best) = matched_root.as_deref() {
            if canonical != best {
                break;
            }
        } else {
            if current.strip_prefix(Path::new(&canonical)).is_err() {
                continue;
            }
            matched_root = Some(canonical.clone());
        }
        let Ok(cur_rel) = current.strip_prefix(Path::new(&canonical)) else {
            continue;
        };
        if let Ok(inc_rel) = incoming.strip_prefix(Path::new(&replaced)) {
            if inc_rel == cur_rel {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

pub(crate) fn replaced_roots(conn: &Connection, root: &str) -> rusqlite::Result<Vec<String>> {
    conn.prepare(
        "SELECT replaced_root FROM project_root_replaced WHERE canonical_root=?1 ORDER BY ordinal",
    )?
    .query_map([root], |row| row.get(0))?
    .collect()
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Request {
    pub project_id: String,
    pub from_root: String,
    pub to_root: String,
    pub request_key: Option<String>,
    pub expected_registration_revision: Option<String>,
    pub confirm_token: Option<String>,
    pub actor: Option<String>,
}

impl Request {
    fn normalize(&mut self) -> Result<(), RegistryError> {
        if self.request_key.as_ref().is_some_and(|key| {
            key.is_empty() || key.len() > 200 || !key.bytes().all(|b| (b' '..=b'~').contains(&b))
        }) {
            return Err(domain(
                "invalid_request",
                "requestKey must be 1 to 200 printable ASCII bytes",
            ));
        }
        // The source is a registry key, not a path to resolve on disk.
        self.from_root = crate::unicode_path(&crate::lexical_path(Path::new(&self.from_root)))?;
        Ok(())
    }

    fn digest(&self) -> String {
        digest(json!({
            "projectId": self.project_id,
            "fromRoot": self.from_root,
            "expectedRegistrationRevision": self.expected_registration_revision,
            "toRoot": self.to_root,
            "confirmToken": self.confirm_token,
        }))
    }

    fn cached(&self, conn: &Connection) -> Result<Option<Vec<u8>>, RegistryError> {
        let Some(key) = &self.request_key else {
            return Ok(None);
        };
        let receipt: Option<(String, String)> = conn.query_row(
            "SELECT request_digest,response_json FROM relocate_root_receipt WHERE request_key=?1",
            [key], |r| Ok((r.get(0)?, r.get(1)?)),
        ).optional()?;
        if let Some((saved, response)) = receipt {
            if saved != self.digest() {
                return Err(domain(
                    "request_key_conflict",
                    "requestKey was already used for a different relocation",
                ));
            }
            return Ok(Some(response.into_bytes()));
        }
        if conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM registry_journal WHERE request_key=?1 AND op<>?2)",
            params![key, OP],
            |r| r.get::<_, bool>(0),
        )? {
            return Err(domain(
                "request_key_reused_across_ops",
                "requestKey was already used by another operation",
            ));
        }
        Ok(None)
    }

    fn source_error(&self, code: &str, message: impl Into<String>) -> RegistryError {
        self.folder_error(code, message, "fromRoot", &self.from_root, json!({}))
    }

    fn destination_error(&self, code: &str, message: impl Into<String>) -> RegistryError {
        self.folder_error(code, message, "toRoot", &self.to_root, json!({}))
    }

    fn folder_error(
        &self,
        code: &str,
        message: impl Into<String>,
        which: &str,
        root: &str,
        mut detail: Value,
    ) -> RegistryError {
        detail["which"] = json!(which);
        detail["root"] = json!(root);
        RegistryError::Domain {
            code: code.into(),
            message: message.into(),
            detail: Some(detail),
        }
    }
}

pub(crate) fn digest(mut value: Value) -> String {
    value.sort_all_objects();
    blake3::hash(value.to_string().as_bytes())
        .to_hex()
        .to_string()
}

pub enum Precheck {
    Cached(Vec<u8>),
    Ready(Box<Plan>),
}

pub struct Plan {
    request: Request,
    source: Source,
    target: Target,
    busy: BusyInputs,
}

impl Plan {
    pub fn project_id(&self) -> &str {
        &self.request.project_id
    }

    pub fn from_root(&self) -> &str {
        &self.request.from_root
    }
    pub fn to_root(&self) -> &str {
        &self.request.to_root
    }
    pub fn busy_inputs(&self) -> &BusyInputs {
        &self.busy
    }

    pub fn summary(&self, suffix: &str) -> Result<String, RegistryError> {
        use crate::{
            agent::OPERATOR_SUMMARY_LIMIT,
            folder_approval::prompt::{fit, fit_without_shortening_leaf, Folder},
            prompt_text::{escape_prefix, quote_verbatim},
        };
        let from = &self.request.from_root;
        let to = &self.request.to_root;
        let name = &self.source.project_name;
        let quoted_name = quote_verbatim(name);
        let long_folders = [vec![
            Folder::new(" from ", from, ""),
            Folder::new(" to ", to, " and approve it"),
        ]];
        let short_folders = [vec![
            Folder::new(" from ", from, ""),
            Folder::new(" to ", to, ""),
        ]];
        let wordings = [
            ("Update registered folder for project ", &long_folders[..]),
            ("Update and approve ", &short_folders[..]),
        ];
        // Use the shorter wording before abbreviating a recognizable folder name.
        for fit_paths in [fit_without_shortening_leaf, fit] {
            for (prefix, folders) in wordings {
                if let Some(summary) = fit_paths(&format!("{prefix}{quoted_name}"), suffix, folders)
                {
                    return Ok(summary);
                }
            }
        }
        // Only if the project name itself leaves no room even for elided paths,
        // shorten the name while keeping both elided paths and the paired suffix.
        for fit_paths in [fit_without_shortening_leaf, fit] {
            for (prefix, folders) in wordings {
                let Some(empty_name_summary) =
                    fit_paths(&format!("{prefix}\"…\""), suffix, folders)
                else {
                    continue;
                };
                let spare =
                    OPERATOR_SUMMARY_LIMIT.saturating_sub(empty_name_summary.chars().count());
                if spare == 0 {
                    continue;
                }
                let shortened = escape_prefix(name, spare).replace('"', "\\\"");
                if !shortened.is_empty() {
                    if let Some(summary) =
                        fit_paths(&format!("{prefix}\"{shortened}…\""), suffix, folders)
                    {
                        return Ok(summary);
                    }
                }
            }
        }
        Err(domain(
            "operator_summary_too_long",
            "Both folder paths and the project must fit in one presence prompt",
        ))
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Source {
    project_name: String,
    binding: Option<BindingRow>,
    revision: Revision,
    key: Option<RootKey>,
    added_at: i64,
    roots: Vec<(String, String)>,
}

impl Source {
    fn read(conn: &Connection, req: &Request) -> Result<Self, RegistryError> {
        let project_name = conn
            .query_row(
                "SELECT name FROM project WHERE project_id=?1",
                [&req.project_id],
                |r| r.get(0),
            )
            .optional()?
            .ok_or_else(|| domain("not_found", "The project does not exist"))?;
        if crate::rootless::is_rootless(conn, &req.project_id)? {
            return Err(domain(
                "project_rootless",
                "A rootless project has no folder to relocate",
            ));
        }
        let (owner, added_at) = conn
            .query_row(
                "SELECT project_id,added_at FROM project_root WHERE canonical_root=?1",
                [&req.from_root],
                |r| Ok((r.get::<_, String>(0)?, r.get(1)?)),
            )
            .optional()?
            .ok_or_else(|| {
                req.source_error("root_not_registered", "The source folder is not registered")
            })?;
        if owner != req.project_id {
            return Err(conflict(conn, req, "fromRoot", &req.from_root, &owner)?);
        }
        let binding = binding::active_binding(conn, &req.from_root)?;
        let revision = Snapshot::read(conn)?.registration(conn, &req.project_id, &req.from_root)?;
        if let Some(expected) = &req.expected_registration_revision {
            let (since, hash) = Revision::parse(expected).ok_or_else(|| {
                req.source_error(
                    "invalid_request",
                    "expectedRegistrationRevision must be a rev1 registration revision",
                )
            })?;
            if revision.hash != hash
                || !revision.unchanged_since(conn, since, &req.project_id, &req.from_root)?
            {
                return Err(req.source_error(
                    "binding_stale",
                    "The source folder's registration has changed",
                ));
            }
        }
        let mut stmt = conn.prepare(
            "SELECT canonical_root,project_id FROM project_root ORDER BY canonical_root",
        )?;
        let roots = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?;
        Ok(Self {
            project_name,
            binding,
            revision,
            key: stored_key(conn, &req.from_root)?,
            added_at,
            roots,
        })
    }
}

fn stored_key(conn: &Connection, root: &str) -> rusqlite::Result<Option<RootKey>> {
    conn.query_row(
        "SELECT root_key_kind,root_key FROM project_root WHERE canonical_root=?1 AND root_key IS NOT NULL",
        [root], |r| Ok(RootKey { kind: r.get(0)?, root_key: r.get(1)? }),
    ).optional()
}

fn name(conn: &Connection, project: &str) -> rusqlite::Result<String> {
    conn.query_row(
        "SELECT name FROM project WHERE project_id=?1",
        [project],
        |r| r.get(0),
    )
}

fn conflict(
    conn: &Connection,
    req: &Request,
    which: &str,
    root: &str,
    owner: &str,
) -> rusqlite::Result<RegistryError> {
    Ok(req.folder_error(
        "root_conflict",
        "The folder belongs to a different project",
        which,
        root,
        json!({"projectId": owner, "projectName": name(conn, owner)?}),
    ))
}

fn overlaps(a: &str, b: &str) -> bool {
    Path::new(a).starts_with(b) || Path::new(b).starts_with(a)
}

#[derive(Debug, PartialEq, Eq)]
struct Target {
    checkout: Checkout,
    owned_remotes: BTreeSet<(String, String, String)>,
    old_repository: Option<String>,
    repository: Option<String>,
    registered: bool,
    binding: Option<BindingRow>,
    key: Option<RootKey>,
    source_override: Option<String>,
    destination_override: Option<String>,
    carry_source_override: bool,
    replaced_roots: Vec<String>,
}

impl Target {
    fn read(conn: &Connection, req: &Request, source: &Source) -> Result<Self, RegistryError> {
        canonical(&req.to_root).map_err(|error| match error {
            RegistryError::Domain { code, message, .. } => req.destination_error(&code, message),
            other => other,
        })?;
        let is_directory = binding::read_root(&req.to_root, |root| Path::new(root).is_dir())
            .map_err(|error| req.destination_error("root_not_found", error.message))?;
        if !is_directory {
            return Err(
                req.destination_error("root_not_a_directory", "The destination is not a directory")
            );
        }
        if req.from_root == req.to_root {
            return Err(req.destination_error(
                "invalid_request",
                "The source and destination must be different folders",
            ));
        }
        let destination = source.roots.iter().find(|(root, _)| root == &req.to_root);
        if let Some((_, owner)) = destination.filter(|(_, owner)| owner != &req.project_id) {
            return Err(conflict(conn, req, "toRoot", &req.to_root, owner)?);
        }
        if let Some((root, owner)) = source.roots.iter().find(|(root, _)| {
            root != &req.from_root && root != &req.to_root && overlaps(root, &req.to_root)
        }) {
            return Err(req.folder_error(
                "root_nested",
                "The destination overlaps a registered folder",
                "toRoot",
                &req.to_root,
                json!({"projectId": owner, "existingRoot": root}),
            ));
        }
        let mut stmt = conn.prepare(
            "SELECT canonical_parent FROM derived_root_parent ORDER BY canonical_parent",
        )?;
        for container in stmt.query_map([], |r| r.get::<_, String>(0))? {
            let container = container?;
            if overlaps(&container, &req.to_root) {
                return Err(req.folder_error(
                    "root_overlaps_container",
                    "The destination overlaps an attached worker container",
                    "toRoot",
                    &req.to_root,
                    json!({"container": container}),
                ));
            }
        }
        let (remotes, remotes_error) = crate::ownership::root_remotes(conn, &req.to_root)?;
        if remotes_error.is_some() {
            return Err(req.destination_error(
                "remotes_unreadable",
                "The destination's Git configuration cannot be read",
            ));
        }
        let repository = root_keys::choose(&remotes, None).map(|key| key.root_key);
        let shared = crate::log_schema::log_enabled(conn)?;
        let stored_remote = source
            .key
            .as_ref()
            .filter(|key| key.kind == "remote")
            .map(|key| key.root_key.as_str());
        let readable_source = if !shared || stored_remote.is_none() {
            source_repository(conn, &req.from_root)?
        } else {
            None
        };
        let old_repository = stored_remote
            .map(str::to_owned)
            .or_else(|| readable_source.clone());
        if let Some(remote) = &repository {
            let owner: Option<String> = conn
                .query_row(
                    "SELECT project_id FROM project_root_key WHERE kind='remote' AND root_key=?1",
                    [remote],
                    |r| r.get(0),
                )
                .optional()?;
            if let Some(owner) = owner.as_ref().filter(|owner| *owner != &req.project_id) {
                return Err(req.folder_error("repository_owned", "Another project owns the destination repository", "toRoot", &req.to_root,
                    json!({"repository": remote, "projectId": owner, "projectName": name(conn, owner)?})));
            }
            let has_repositories = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM project_root_key WHERE kind='remote' AND project_id=?1)",
                [&req.project_id], |r| r.get::<_, bool>(0),
            )?;
            if stored_remote.is_some_and(|old| old != remote)
                || ((shared || has_repositories) && owner.is_none())
                || (!shared && readable_source.as_ref().is_some_and(|old| old != remote))
            {
                let mut detail = json!({"newRepository": remote});
                if let Some(old) = &old_repository {
                    detail["oldRepository"] = json!(old);
                }
                return Err(req.folder_error(
                    "different_repository",
                    "Relocating cannot change the project's repository ownership",
                    "toRoot",
                    &req.to_root,
                    detail,
                ));
            }
        }

        let checkout = Checkout::read(&req.to_root);
        let source_override = override_json(conn, &req.from_root)?;
        let carry_source_override = if repository.is_some() && repository == old_repository {
            if let Some(value) = &source_override {
                let names: Vec<String> =
                    serde_json::from_str(value).map_err(crate::shared_entry::decode_error)?;
                let mut after = remotes.clone();
                for remote in &mut after {
                    remote.owned = names.contains(&remote.name);
                }
                // A former override must not select a different repository on
                // the new checkout just because both have the same remote name.
                root_keys::choose(&after, None).map(|key| key.root_key) == repository
            } else {
                false
            }
        } else {
            false
        };
        let target = Self {
            checkout,
            repository,
            old_repository,
            owned_remotes: remotes
                .iter()
                .filter(|r| r.owned)
                .map(|r| {
                    (
                        r.name.clone(),
                        r.owner.to_lowercase(),
                        r.repo.to_lowercase(),
                    )
                })
                .collect(),
            registered: destination.is_some(),
            binding: binding::active_binding(conn, &req.to_root)?,
            key: stored_key(conn, &req.to_root)?,
            source_override,
            destination_override: override_json(conn, &req.to_root)?,
            carry_source_override,
            replaced_roots: merge_history(
                replaced_roots(conn, &req.to_root)?,
                replaced_roots(conn, &req.from_root)?,
                req,
            ),
        };
        target.check_token(conn, req, source)?;
        if !target.checkout.can_approve() {
            return Err(req.destination_error(
                "root_identity_unverifiable",
                "The destination folder's identity cannot be verified",
            ));
        }
        Ok(target)
    }

    fn check_token(
        &self,
        conn: &Connection,
        req: &Request,
        source: &Source,
    ) -> Result<(), RegistryError> {
        let old_kind = match &source.binding {
            None => "unknown",
            Some(b) if b.folder.is_some() => "folder",
            Some(_) => "git",
        };
        let new_kind = if self.checkout.git_dir.is_some() {
            "git"
        } else {
            "folder"
        };
        let proven = source.binding.as_ref().is_some_and(|binding| {
            self.checkout.matches_binding(binding)
                || (old_kind == "git"
                    && source.key.as_ref().is_some_and(|key| {
                        key.kind == "remote" && self.repository.as_ref() == Some(&key.root_key)
                    }))
        });
        let token_hash = |since| {
            digest(json!({
                "projectId": req.project_id,
                "fromRoot": req.from_root,
                "sourceStateHash": source.revision.hash,
                "press1Seq": since,
                "toRoot": req.to_root,
                "observedTarget": {
                    "rootFileId": self.checkout.root_file,
                    "gitDir": self.checkout.git_dir,
                    "checkoutToken": self.checkout.token,
                    "folderIdentity": self.checkout.folder,
                    "sortedOwnedRemotes": self.owned_remotes,
                },
            }))
        };
        let stale = match &req.confirm_token {
            Some(provided) => {
                if let Some((since, hash)) = parse_token(provided, "rel1:", 64) {
                    if token_hash(since) == hash
                        && source.revision.unchanged_since(
                            conn,
                            since,
                            &req.project_id,
                            &req.from_root,
                        )?
                    {
                        return Ok(());
                    }
                }
                true
            }
            None if proven => return Ok(()),
            None => false,
        };
        let mut detail = json!({"oldKind": old_kind, "newKind": new_kind});
        if stale {
            detail["nowMatches"] = json!(proven);
        }
        if let Some(old) = &self.old_repository {
            detail["oldRepository"] = json!(old);
        }
        if let Some(new) = &self.repository {
            detail["newRepository"] = json!(new);
        }
        if !proven {
            detail["reason"] = json!(match (old_kind, new_kind) {
                ("unknown", _) => "source_unverified",
                ("git", "folder") => "git_to_plain",
                ("folder", "git") => "plain_to_git",
                ("git", "git") => "different_checkout",
                _ => "different_folder",
            });
            let since = source.revision.generation;
            detail["confirmToken"] = json!(format!("rel1:{since}:{}", token_hash(since)));
        }
        let (code, message) = if stale {
            (
                "different_target_stale",
                "The destination changed since it was checked",
            )
        } else {
            (
                "different_target",
                "Confirm that this different folder is the intended destination",
            )
        };
        Err(req.folder_error(code, message, "toRoot", &req.to_root, detail))
    }
}

fn source_repository(conn: &Connection, root: &str) -> rusqlite::Result<Option<String>> {
    let names = crate::ownership::effective_owned_names(conn, root)?;
    let remotes = binding::read_root(root, move |root| {
        let path = Path::new(root);
        // Check from the top down, so we never traverse a replacement symlink.
        let ancestors: Vec<_> = path.ancestors().collect();
        if ancestors
            .into_iter()
            .rev()
            .any(|entry| !entry.symlink_metadata().is_ok_and(|m| m.is_dir()))
        {
            return None;
        }
        binding::github_remotes_now(path).ok()
    })
    .ok()
    .flatten();
    Ok(remotes.and_then(|mut remotes| {
        for remote in &mut remotes {
            remote.owned = names.contains(&remote.name);
        }
        root_keys::choose(&remotes, None).map(|key| key.root_key)
    }))
}

fn override_json(conn: &Connection, root: &str) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT remotes_json FROM root_owned_remotes WHERE canonical_root=?1",
        [root],
        |r| r.get(0),
    )
    .optional()
}

fn merge_history(mut destination: Vec<String>, source: Vec<String>, req: &Request) -> Vec<String> {
    destination.extend(source);
    destination.push(req.from_root.clone());
    let mut seen = BTreeSet::new();
    let mut newest: Vec<_> = destination
        .into_iter()
        .rev()
        .filter(|root| root != &req.to_root && seen.insert(root.clone()))
        .take(16)
        .collect();
    newest.reverse();
    newest
}

/// Local execution checkpoints and sessions used to check whether work is still active.
pub struct BusyInputs {
    pub checkpoints: Vec<Checkpoint>,
    pub sessions: Vec<Session>,
}

pub struct Checkpoint {
    pub agent_id: String,
    pub name: String,
    pub state: &'static str,
}

#[derive(Clone)]
pub struct Session {
    pub agent_id: String,
    pub name: String,
    pub harness: Option<String>,
    pub session_id: Option<String>,
}

struct MatchingSession {
    rowid: i64,
    session: Session,
    root: Option<String>,
}

fn matching_sessions(
    conn: &Connection,
    req: &Request,
    roots: &[(String, String)],
) -> rusqlite::Result<Vec<MatchingSession>> {
    let from = Path::new(&req.from_root);
    let nested: Vec<_> = roots
        .iter()
        .map(|(root, _)| Path::new(root))
        .filter(|root| *root != from && root.starts_with(from))
        .collect();
    let mut stmt = conn.prepare(
        "SELECT s.rowid,s.agent_id,COALESCE(a.name,s.agent_id),s.harness,s.session_id,s.project_root,
                COALESCE(a.project_id=?1 AND a.terminal_reason IS NULL,0)
         FROM session_binding s LEFT JOIN agent a ON a.agent_id=s.agent_id
         WHERE s.ended_at_ms IS NULL
         ORDER BY s.agent_id,s.project_root,s.rowid",
    )?;
    let rows = stmt.query_map([&req.project_id], |r| {
        Ok((
            MatchingSession {
                rowid: r.get(0)?,
                session: Session {
                    agent_id: r.get(1)?,
                    name: r.get(2)?,
                    harness: r.get(3)?,
                    session_id: r.get(4)?,
                },
                root: r.get(5)?,
            },
            r.get::<_, bool>(6)?,
        ))
    })?;
    let mut matching = Vec::new();
    for row in rows {
        let (row, live_in_project) = row?;
        let matches = match row.root.as_deref() {
            None | Some("") => live_in_project,
            Some(root) => {
                let path = Path::new(root);
                path.starts_with(from) && !nested.iter().any(|nested| path.starts_with(nested))
            }
        };
        if matches {
            matching.push(row);
        }
    }
    Ok(matching)
}

fn busy_inputs(
    conn: &Connection,
    req: &Request,
    sessions: &[MatchingSession],
) -> rusqlite::Result<BusyInputs> {
    // Archive and move checkpoints share agent_move and the same terminal steps.
    let session_agents: BTreeSet<_> = sessions
        .iter()
        .map(|s| s.session.agent_id.as_str())
        .collect();
    let mut stmt = conn.prepare(
        "SELECT DISTINCT a.agent_id,a.name,m.kind,COALESCE(a.project_id=?1 AND a.terminal_reason IS NULL,0)
         FROM agent_move m JOIN agent a ON a.agent_id=m.agent_id
         WHERE m.step NOT IN ('released','aborted','done','taken_over')
         ORDER BY a.agent_id,m.kind",
    )?;
    let rows = stmt.query_map([&req.project_id], |r| {
        Ok((
            Checkpoint {
                agent_id: r.get(0)?,
                name: r.get(1)?,
                state: if r.get::<_, Option<String>>(2)?.as_deref() == Some("archive") {
                    "archiving"
                } else {
                    "moving"
                },
            },
            r.get::<_, bool>(3)?,
        ))
    })?;
    let mut checkpoints = Vec::new();
    for row in rows {
        let (row, live_in_project) = row?;
        if live_in_project || session_agents.contains(row.agent_id.as_str()) {
            checkpoints.push(row);
        }
    }
    Ok(BusyInputs {
        checkpoints,
        sessions: sessions.iter().map(|s| s.session.clone()).collect(),
    })
}

impl RegistryStore {
    /// Check a retry and the registered source before probing the destination.
    pub fn relocate_root_receipt(
        &self,
        mut request: Request,
    ) -> Result<Option<Vec<u8>>, RegistryError> {
        request.normalize()?;
        self.read(|conn| {
            Ok((|| {
                let cached = request.cached(conn)?;
                if cached.is_none() {
                    Source::read(conn, &request)?;
                }
                Ok(cached)
            })())
        })?
    }

    pub fn precheck_relocate_root(&self, mut request: Request) -> Result<Precheck, RegistryError> {
        request.normalize()?;
        self.read(|conn| {
            Ok((|| {
                if let Some(reply) = request.cached(conn)? {
                    return Ok(Precheck::Cached(reply));
                }
                let source = Source::read(conn, &request)?;
                let target = Target::read(conn, &request, &source)?;
                let sessions = matching_sessions(conn, &request, &source.roots)?;
                let busy = busy_inputs(conn, &request, &sessions)?;
                Ok(Precheck::Ready(Box::new(Plan {
                    request,
                    source,
                    target,
                    busy,
                })))
            })())
        })?
    }
}

pub struct Commit {
    pub reply: Vec<u8>,
    pub changed: bool,
}

impl JournalWriter<'_> {
    pub fn relocate_root(
        &self,
        plan: Plan,
        now: i64,
        check_busy: impl Fn(&BusyInputs) -> Result<(), RegistryError>,
    ) -> Result<Commit, RegistryError> {
        let mut failure = None;
        let result = self.with_where_changes(|tx| {
            match self.relocate_in(tx, &plan, now, check_busy) {
                Ok(result) => Ok(result),
                Err(error) => {
                    failure = Some(error);
                    // The transaction must roll back even after a domain refusal.
                    Err(rusqlite::Error::QueryReturnedNoRows)
                }
            }
        });
        if let Some(error) = failure {
            return Err(error);
        }
        let (commit, notify) = result.map_err(RegistryError::Store)?;
        if !notify.keys.is_empty() {
            self.store.notify_session_changes(notify.keys);
        }
        for agent_id in notify.resync_agents {
            self.store.notify_session_batch(Vec::new(), Some(agent_id));
        }
        Ok(commit)
    }

    fn relocate_in(
        &self,
        tx: &Transaction<'_>,
        plan: &Plan,
        now: i64,
        check_busy: impl Fn(&BusyInputs) -> Result<(), RegistryError>,
    ) -> Result<(Commit, SessionNotify), RegistryError> {
        let req = &plan.request;
        if let Some(reply) = req.cached(tx)? {
            return Ok((
                Commit {
                    reply,
                    changed: false,
                },
                SessionNotify::default(),
            ));
        }
        let stale = || {
            domain(
                "operator_approval_stale",
                "The relocation changed during operator approval; check the folders again",
            )
        };
        let source = Source::read(tx, req).map_err(|e| match &e {
            RegistryError::Domain { code, .. } if code == "binding_stale" => e,
            _ => stale_on_domain(e, &stale),
        })?;
        if source.binding != plan.source.binding
            || source.project_name != plan.source.project_name
            || source.key != plan.source.key
            || source.added_at != plan.source.added_at
            || source.revision.hash != plan.source.revision.hash
            || !source.revision.unchanged_since(
                tx,
                plan.source.revision.generation,
                &req.project_id,
                &req.from_root,
            )?
        {
            return Err(stale());
        }
        let target = Target::read(tx, req, &source).map_err(|e| stale_on_domain(e, &stale))?;
        if target != plan.target {
            return Err(stale());
        }
        let sessions = matching_sessions(tx, req, &source.roots)?;
        let busy = busy_inputs(tx, req, &sessions)?;
        check_busy(&busy)?;

        let (binding, registration_epoch) = match target.binding.as_ref() {
            Some(active) if target.registered && target.checkout.matches_binding(active) => {
                (None, active.epoch.clone())
            }
            active => {
                let prepared = binding::prepare_binding(&req.to_root, &self.ids)
                    .map_err(|e| stale_on_domain(e, &stale))?;
                // Preparing a Git binding may create its first marker, but may not
                // change any other identity fact that was presented for approval.
                let current = Checkout::read(&req.to_root);
                if !target.checkout.matches(&current) || !prepared.still_present() {
                    return Err(stale());
                }
                let payload = prepared.payload(&req.project_id, active.map(|b| b.epoch.clone()));
                let epoch = payload.registration_epoch.clone();
                (Some(payload), epoch)
            }
        };
        let root_key = target
            .key
            .as_ref()
            .or(source.key.as_ref())
            .filter(|key| {
                if key.kind == "remote" {
                    target.repository.as_ref() == Some(&key.root_key)
                } else {
                    target.repository.is_none()
                }
            })
            .cloned();
        let owned_override = if target.carry_source_override {
            target.source_override
        } else {
            target.destination_override
        };
        let entry = Entry {
            project_id: req.project_id.clone(),
            from_root: req.from_root.clone(),
            to_root: req.to_root.clone(),
            already_registered: target.registered,
            added_at: source.added_at,
            root_key,
            replaced_roots: target.replaced_roots,
            binding,
            registration_epoch,
            owned_override,
        };
        let payload = json!(&entry);
        let seq = append(
            tx,
            OP,
            &payload,
            req.actor.as_deref().unwrap_or("operator"),
            req.request_key.as_deref(),
            now,
            self.principal,
        )?;
        entry.apply(tx, seq, now)?;
        let (affected, notify) = rewrite_sessions(tx, req, sessions)?;
        let mut checkouts = binding::Checkouts::of(&req.to_root);
        for (root, owner) in &source.roots {
            if owner == &req.project_id && root != &req.from_root {
                checkouts.probe(root);
            }
        }
        let mut project = self.project_view(tx, &req.project_id, "local", None, &checkouts)?;
        Snapshot::read(tx)?.fill(tx, std::slice::from_mut(&mut project))?;
        for record in project.root_records.iter_mut().flatten() {
            record.file_id = binding::root_file_id(&record.root).ok().flatten();
        }
        let response = json!({"result": {
            "project": project, "fromRoot": req.from_root, "toRoot": req.to_root,
            "replacedRoots": entry.replaced_roots, "affectedAgents": affected,
        }})
        .to_string();
        check_busy(&busy)?;
        complete_journal_row(tx, seq, &payload, &response)?;
        if let Some(key) = &req.request_key {
            tx.execute(
                "INSERT INTO relocate_root_receipt VALUES (?1,?2,?3,?4)",
                params![key, req.digest(), response, now],
            )?;
        }
        Ok((
            Commit {
                reply: response.into_bytes(),
                changed: true,
            },
            notify,
        ))
    }
}

fn stale_on_domain(error: RegistryError, stale: &impl Fn() -> RegistryError) -> RegistryError {
    if matches!(error, RegistryError::Domain { .. }) {
        stale()
    } else {
        error
    }
}

#[derive(Serialize, Deserialize)]
struct Entry {
    project_id: String,
    from_root: String,
    to_root: String,
    already_registered: bool,
    added_at: i64,
    root_key: Option<RootKey>,
    replaced_roots: Vec<String>,
    binding: Option<binding::BindPayload>,
    registration_epoch: String,
    owned_override: Option<String>,
}

impl Entry {
    fn apply(&self, tx: &Transaction<'_>, seq: i64, now: i64) -> rusqlite::Result<()> {
        binding::apply_remove_root(
            tx,
            &RemoveRootRequest {
                project_id: self.project_id.clone(),
                root: self.from_root.clone(),
                actor: None,
            },
            seq,
        )?;
        if !self.already_registered {
            tx.execute(
                "INSERT INTO project_root(canonical_root,project_id,added_at) VALUES (?1,?2,?3)",
                params![self.to_root, self.project_id, self.added_at],
            )?;
        }
        tx.execute(
            "UPDATE project_root SET root_key_kind=?2,root_key=?3 WHERE canonical_root=?1",
            params![
                self.to_root,
                self.root_key.as_ref().map(|k| &k.kind),
                self.root_key.as_ref().map(|k| &k.root_key),
            ],
        )?;
        tx.execute(
            "DELETE FROM project_root_replaced WHERE canonical_root=?1",
            [&self.to_root],
        )?;
        for (ordinal, root) in (0_i64..).zip(&self.replaced_roots) {
            tx.execute(
                "INSERT INTO project_root_replaced VALUES (?1,?2,?3)",
                params![self.to_root, ordinal, root],
            )?;
        }
        if let Some(binding) = &self.binding {
            binding::apply_bind(tx, binding, seq)?;
        }
        tx.execute(
            "INSERT INTO root_approval(registration_epoch,approved_seq) VALUES (?1,?2)
             ON CONFLICT(registration_epoch) DO UPDATE SET approved_seq=excluded.approved_seq",
            params![self.registration_epoch, seq],
        )?;
        tx.execute(
            "DELETE FROM root_owned_remotes WHERE canonical_root IN (?1,?2)",
            params![self.from_root, self.to_root],
        )?;
        if let Some(override_json) = &self.owned_override {
            tx.execute(
                "INSERT INTO root_owned_remotes VALUES (?1,?2)",
                params![self.to_root, override_json],
            )?;
        }
        tx.execute(
            "INSERT OR IGNORE INTO project_alias(old_id,project_id,created_at) VALUES (?1,?2,?3)",
            params![
                crate::implicit_project_id(&self.to_root),
                self.project_id,
                now
            ],
        )?;
        Ok(())
    }
}

pub(crate) fn replay(
    tx: &Transaction<'_>,
    seq: i64,
    payload: Value,
    now: i64,
) -> rusqlite::Result<()> {
    let entry: Entry =
        serde_json::from_value(payload).map_err(crate::shared_entry::decode_error)?;
    entry.apply(tx, seq, now)
}

#[derive(Default)]
struct SessionNotify {
    keys: Vec<crate::SessionChangeKey>,
    resync_agents: BTreeSet<String>,
}

fn rewrite_sessions(
    tx: &Transaction<'_>,
    req: &Request,
    sessions: Vec<MatchingSession>,
) -> Result<(Vec<Value>, SessionNotify), RegistryError> {
    let mut agents = BTreeMap::<String, (String, BTreeMap<String, String>)>::new();
    let mut notify = SessionNotify::default();
    for row in sessions {
        let Some(old) = row.root else { continue };
        let Ok(suffix) = Path::new(&old).strip_prefix(&req.from_root) else {
            continue;
        };
        let new = if suffix.as_os_str().is_empty() {
            req.to_root.clone()
        } else {
            crate::unicode_path(&Path::new(&req.to_root).join(suffix))?
        };
        tx.execute(
            "UPDATE session_binding SET project_root=?2 WHERE rowid=?1",
            params![row.rowid, new],
        )?;
        match (row.session.harness, row.session.session_id) {
            (Some(harness), Some(session_id)) => notify.keys.push(crate::SessionChangeKey {
                agent_id: row.session.agent_id.clone(),
                harness,
                session_id,
            }),
            _ => {
                notify.resync_agents.insert(row.session.agent_id.clone());
            }
        }
        agents
            .entry(row.session.agent_id)
            .or_insert_with(|| (row.session.name, BTreeMap::new()))
            .1
            .insert(old, new);
    }
    let affected = agents.into_iter().map(|(agent_id, (name, paths))| json!({
        "agentId": agent_id, "name": name,
        "sessionRoots": paths.into_iter().map(|(from, to)| json!({"from": from, "to": to})).collect::<Vec<_>>(),
    })).collect();
    Ok((affected, notify))
}
