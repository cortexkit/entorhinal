//! Stable machine-neutral root names. A key is chosen when a root is inserted
//! or explicitly filled; the journal, not today's checkout configuration, owns it.

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{collections::BTreeSet, path::Path};

use crate::{
    canonical_query_path,
    mutations::{append, canonical, domain, root_conflict, Action},
    shared_entry::RootKeyMapping,
    GitRemote, JournalWriter, RegistryError, RegistryStore, RootRecord,
};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RootKey {
    pub kind: String,
    pub root_key: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct ReleaseRootKey {
    pub project_id: String,
    pub kind: String,
    pub root_key: String,
}

pub(crate) fn clear_unowned_mappings(tx: &Transaction<'_>) -> rusqlite::Result<()> {
    tx.execute("UPDATE project_root SET root_key=NULL,root_key_kind=NULL WHERE root_key IS NOT NULL AND NOT EXISTS(SELECT 1 FROM project_root_key k WHERE k.project_id=project_root.project_id AND k.kind=project_root.root_key_kind AND k.root_key=project_root.root_key)", [])?;
    Ok(())
}

pub(crate) fn release(tx: &Transaction<'_>, key: &ReleaseRootKey) -> rusqlite::Result<()> {
    tx.execute(
        "DELETE FROM project_root_key WHERE project_id=?1 AND kind=?2 AND root_key=?3",
        [&key.project_id, &key.kind, &key.root_key],
    )?;
    // Other machines keep their checkout registration when shared identity no
    // longer owns its key, just as when a superseding snapshot drops a key.
    clear_unowned_mappings(tx)
}

/// Select only effective owned remotes. Secondary remotes intentionally do not
/// reserve another key: every root has at most one machine-neutral name.
pub(crate) fn choose(remotes: &[GitRemote], label: Option<&str>) -> Option<RootKey> {
    let remote = remotes
        .iter()
        .filter(|r| r.owned)
        .map(|r| format!("{}/{}", r.owner.to_lowercase(), r.repo.to_lowercase()))
        .min();
    remote
        .map(|root_key| RootKey {
            kind: "remote".into(),
            root_key,
        })
        .or_else(|| {
            label.map(|root_key| RootKey {
                kind: "label".into(),
                root_key: root_key.into(),
            })
        })
}

pub(crate) fn incoming(
    conn: &Connection,
    project: &str,
    root: &str,
    label: Option<&str>,
) -> Result<Option<RootKey>, RegistryError> {
    if !crate::log_schema::log_enabled(conn)? {
        return Ok(None);
    }
    // Re-registering an existing root must not re-key it after its remotes or
    // ownership names change. Backfill is a separate explicit operation.
    if conn
        .query_row(
            "SELECT 1 FROM project_root WHERE canonical_root=?1",
            [root],
            |r| r.get::<_, i64>(0),
        )
        .optional()?
        .is_some()
    {
        return Ok(None);
    }
    let (remotes, error) = crate::ownership::root_remotes(conn, root)?;
    if error.is_some() {
        return Ok(None);
    }
    checked_key(conn, project, &remotes, label)
}

fn checked_key(
    conn: &Connection,
    project: &str,
    remotes: &[GitRemote],
    label: Option<&str>,
) -> Result<Option<RootKey>, RegistryError> {
    let key = choose(remotes, label);
    if let Some(key) = &key {
        if key.kind == "remote" {
            if let Some(owner) = conn.query_row(
                "SELECT project_id FROM project_root_key WHERE kind='remote' AND root_key=?1 AND project_id<>?2",
                [&key.root_key, project], |r| r.get::<_, String>(0),
            ).optional()? {
                return Err(domain("root_key_exists", format!("{} belongs to project_id {owner}; use attach_root", key.root_key)));
            }
        }
    }
    Ok(key)
}

fn refresh_key(conn: &Connection, project: &str, root: &str) -> Result<RootKey, RegistryError> {
    if !crate::log_schema::log_enabled(conn)? {
        return Err(domain(
            "identity_log_disabled",
            "root keys require an enabled identity log",
        ));
    }
    // Unlike insertion, an explicit refresh must derive a key for a registered root.
    let (remotes, error) = crate::ownership::root_remotes(conn, root)?;
    if let Some(error) = error {
        return Err(domain("remotes_unreadable", error));
    }
    checked_key(conn, project, &remotes, None)?.ok_or_else(|| {
        domain(
            "root_key_unavailable",
            format!("{root} owns no GitHub remote"),
        )
    })
}

pub(crate) fn assign(
    tx: &Transaction<'_>,
    project: &str,
    root: &str,
    key: Option<RootKey>,
    now: i64,
    mappings: &mut Vec<RootKeyMapping>,
) -> rusqlite::Result<()> {
    if let Some(key) = key {
        tx.execute(
            "INSERT OR IGNORE INTO project_root_key(project_id,kind,root_key,created_at) VALUES(?1,?2,?3,?4)",
            params![project, key.kind, key.root_key, now],
        )?;
        tx.execute(
            "UPDATE project_root SET root_key_kind=?1,root_key=?2 WHERE canonical_root=?3 AND project_id=?4",
            [&key.kind, &key.root_key, root, project],
        )?;
        mappings.push(RootKeyMapping {
            canonical_root: root.into(),
            kind: key.kind,
            root_key: key.root_key,
        });
    }
    Ok(())
}

pub(crate) fn journal_assignments(
    tx: &Transaction<'_>,
    mappings: Vec<RootKeyMapping>,
    actor: &str,
    now: i64,
    principal: &str,
) -> Result<Option<i64>, RegistryError> {
    if !mappings.is_empty() {
        return Ok(Some(append(
            tx,
            "root_key.assign",
            &json!({"mappings": mappings}),
            actor,
            None,
            now,
            principal,
        )?));
    }
    Ok(None)
}

pub(crate) fn mapped_key(conn: &Connection, root: &str) -> rusqlite::Result<Option<RootKey>> {
    // Older-schema fixtures must keep their pre-log reply shape as well.
    if !crate::log_schema::log_enabled(conn)? {
        return Ok(None);
    }
    conn.query_row(
        "SELECT root_key_kind,root_key FROM project_root WHERE canonical_root=?1 AND root_key IS NOT NULL",
        [root], |r| Ok(RootKey { kind: r.get(0)?, root_key: r.get(1)? }),
    ).optional()
}

pub(crate) fn shared_repositories(
    conn: &Connection,
    project_id: &str,
    root_records: &[RootRecord],
) -> rusqlite::Result<Vec<String>> {
    let mut local = root_records
        .iter()
        .flat_map(|record| &record.remotes)
        .filter(|remote| remote.owned)
        .map(|remote| {
            format!(
                "{}/{}",
                remote.owner.to_lowercase(),
                remote.repo.to_lowercase()
            )
        })
        .collect::<BTreeSet<_>>();
    // A registered key still covers its repository if the checkout's Git
    // configuration cannot be read.
    let mut statement = conn.prepare_cached(
        "SELECT root_key FROM project_root
         WHERE project_id = ?1 AND root_key_kind = 'remote' AND root_key IS NOT NULL",
    )?;
    for key in statement.query_map([project_id], |row| row.get::<_, String>(0))? {
        local.insert(key?.to_lowercase());
    }

    // The catalog key can outlive every checkout. Require current presence on
    // a peer rather than counting a key (or stale local presence) by itself.
    let mut statement = conn.prepare_cached(
        "SELECT DISTINCT k.root_key FROM project_root_key k
         JOIN folder_presence f ON f.subject_kind = 'project'
             AND f.subject_id = k.project_id AND f.root_key = k.root_key
         WHERE k.project_id = ?1 AND k.kind = 'remote'
             AND NOT EXISTS (SELECT 1 FROM store_origin o WHERE o.machine_id = f.machine)
         ORDER BY k.root_key",
    )?;
    let mut shared = BTreeSet::new();
    for key in statement.query_map([project_id], |row| row.get::<_, String>(0))? {
        let key = key?.to_lowercase();
        if !local.contains(&key) {
            shared.insert(key);
        }
    }
    Ok(shared.into_iter().collect())
}

pub(crate) fn mismatch(key: &RootKey, remotes: &[GitRemote]) -> bool {
    choose(
        remotes,
        (key.kind == "label").then_some(key.root_key.as_str()),
    )
    .as_ref()
        != Some(key)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolveRootKeyRequest {
    pub project_id: String,
    pub kind: String,
    pub root_key: String,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ResolveRootKeyReply {
    pub roots: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AttachRootRequest {
    pub path: String,
    #[serde(default)]
    pub project_id: Option<String>,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub actor: Option<String>,
    #[serde(default)]
    pub request_key: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RefreshRootKeyRequest {
    pub root: String,
}

/// A read-only match, not a reservation: attachment checks again in its write
/// transaction because shared key ownership may change after a preview.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct AttachRootPreview {
    pub project_id: String,
    pub root: String,
    pub root_key: RootKey,
}

pub(crate) fn attach_match(
    conn: &Connection,
    req: &AttachRootRequest,
) -> Result<AttachRootPreview, RegistryError> {
    if let Some(project_id) = &req.project_id {
        crate::rootless::require_folders(conn, project_id)?;
    }
    // Check before touching the checkout, even when the supplied path is absent.
    if !crate::log_schema::log_enabled(conn)? {
        return Err(domain(
            "identity_log_disabled",
            "root keys require an enabled identity log",
        ));
    }
    let root = canonical(&req.path)?;
    let (remotes, error) = crate::ownership::root_remotes(conn, &root)?;
    if let Some(error) = error {
        return Err(domain("remotes_unreadable", error));
    }
    let key = choose(&remotes, req.label.as_deref()).ok_or_else(|| {
        domain(
            "root_key_not_found",
            "no owned remote; supply project_id and label",
        )
    })?;
    let project = if key.kind == "remote" {
        let owner = conn
            .query_row(
                "SELECT project_id FROM project_root_key WHERE kind='remote' AND root_key=?1",
                [&key.root_key],
                |r| r.get::<_, String>(0),
            )
            .optional()?
            .ok_or_else(|| domain("root_key_not_found", &key.root_key))?;
        if req.project_id.as_ref().is_some_and(|id| id != &owner) {
            return Err(domain(
                "root_key_conflict",
                format!("{} belongs to project_id {owner}", key.root_key),
            ));
        }
        owner
    } else {
        let project = req
            .project_id
            .clone()
            .ok_or_else(|| domain("invalid_params", "a label needs project_id"))?;
        if conn
            .query_row(
                "SELECT 1 FROM project_root_key WHERE project_id=?1 AND kind=?2 AND root_key=?3",
                [&project, &key.kind, &key.root_key],
                |r| r.get::<_, i64>(0),
            )
            .optional()?
            .is_none()
        {
            return Err(domain("root_key_not_found", &key.root_key));
        }
        project
    };
    if let Some(owner) = conn
        .query_row(
            "SELECT project_id FROM project_root WHERE canonical_root=?1",
            [&root],
            |r| r.get::<_, String>(0),
        )
        .optional()?
    {
        if owner != project || mapped_key(conn, &root)?.as_ref() != Some(&key) {
            return Err(root_conflict(
                &owner,
                format!("{root} is a root of {owner}"),
            ));
        }
    } else {
        crate::binding::check_root_location(conn, &root)?;
    }
    Ok(AttachRootPreview {
        project_id: project,
        root,
        root_key: key,
    })
}

impl RegistryStore {
    /// Match the same remote or label key used by `attach_root`, without minting
    /// binding tokens, changing database cells, or taking the writer lock.
    pub fn preview_attach_root(
        &self,
        req: AttachRootRequest,
    ) -> Result<AttachRootPreview, RegistryError> {
        self.read(|conn| Ok(attach_match(conn, &req)))?
    }

    pub fn resolve_root_key(
        &self,
        req: ResolveRootKeyRequest,
    ) -> Result<ResolveRootKeyReply, RegistryError> {
        self.read(|conn| {
            if !crate::log_schema::log_enabled(conn)? { return Ok(None); }
            let roots = conn.prepare(
                "SELECT canonical_root FROM project_root WHERE project_id=?1 AND root_key_kind=?2 AND root_key=?3 ORDER BY canonical_root",
            )?.query_map([&req.project_id, &req.kind, &req.root_key], |r| r.get(0))?.collect::<rusqlite::Result<Vec<String>>>()?;
            Ok(Some(ResolveRootKeyReply { roots }))
        })?.ok_or_else(|| domain("identity_log_disabled", "root keys require an enabled identity log"))
    }

    pub fn attach_root(&self, req: AttachRootRequest) -> Result<Vec<u8>, RegistryError> {
        self.with_principal("entorhinal").attach_root(req)
    }

    pub fn refresh_root_key(&self, req: RefreshRootKeyRequest) -> Result<Vec<u8>, RegistryError> {
        self.with_principal("entorhinal").refresh_root_key(req)
    }
}

impl JournalWriter<'_> {
    pub fn refresh_root_key(&self, req: RefreshRootKeyRequest) -> Result<Vec<u8>, RegistryError> {
        self.refresh_root_key_at(req, crate::now_unix_millis())
    }

    pub fn refresh_root_key_at(
        &self,
        mut req: RefreshRootKeyRequest,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        req.root = canonical_query_path(Path::new(&req.root))?.0;
        self.mutation("refresh_root_key", None, |tx| {
            let (project, name) = tx
                .query_row(
                    "SELECT r.project_id,p.name FROM project_root r JOIN project p ON p.project_id=r.project_id WHERE r.canonical_root=?1",
                    [&req.root],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
                )
                .optional()?
                .ok_or_else(|| domain("not_found", format!("{} is not a registered root", req.root)))?;
            let key = refresh_key(tx, &project, &req.root)?;
            let value = json!({"projectId":project,"name":name,"root":req.root,"rootKey":key});
            if let Some(existing) = mapped_key(tx, &req.root)? {
                if existing != key {
                    return Err(domain("root_key_present", format!("{} already has root key {}", req.root, existing.root_key)));
                }
                return Ok(Action { changed: false, seq: None, value, payload: json!({}) });
            }
            // Fill identity in place: replacing the checkout binding would discard approval.
            let mut mappings = Vec::new();
            assign(tx, &project, &req.root, Some(key), now, &mut mappings)?;
            let payload = json!({"mappings":mappings});
            let seq = journal_assignments(tx, mappings, "module", now, self.principal)?;
            Ok(Action { changed: true, seq, value, payload })
        })
    }

    pub fn attach_root(&self, req: AttachRootRequest) -> Result<Vec<u8>, RegistryError> {
        self.attach_root_at(req, crate::now_unix_millis())
    }

    pub fn attach_root_at(
        &self,
        mut req: AttachRootRequest,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        // Refuse before path checks or filesystem writes, even for missing paths.
        if !self.read(crate::log_schema::log_enabled)? {
            return Err(domain(
                "identity_log_disabled",
                "root keys require an enabled identity log",
            ));
        }
        req.path = canonical(&req.path)?;
        let request_key = req.request_key.clone();
        self.mutation("attach_root", request_key.as_deref(), |tx| {
            self.attach_root_in(tx, &req, now, true)
        })
    }

    pub(crate) fn attach_root_in(
        &self,
        tx: &Transaction<'_>,
        req: &AttachRootRequest,
        now: i64,
        bind: bool,
    ) -> Result<Action, RegistryError> {
        let actor = req.actor.clone().unwrap_or_else(|| "module".into());
        let matched = attach_match(tx, req)?;
        let project = matched.project_id;
        let key = matched.root_key;
        if tx
            .query_row(
                "SELECT 1 FROM project_root WHERE canonical_root=?1",
                [&req.path],
                |r| r.get::<_, i64>(0),
            )
            .optional()?
            .is_some()
        {
            return Ok(Action {
                changed: false,
                seq: None,
                value: json!({"projectId":project,"root":req.path,"rootKey":key}),
                payload: json!({}),
            });
        }
        let binding = if bind {
            crate::binding::fresh_binding(&req.path, &project, &self.ids)?
        } else {
            None
        };
        let payload = json!({"root":req.path,"projectId":project,"binding":binding});
        let seq = append(
            tx,
            "attach_root",
            &payload,
            &actor,
            req.request_key.as_deref(),
            now,
            self.principal,
        )?;
        replay_attach(tx, seq, &payload, now)?;
        let mut mappings = Vec::new();
        assign(
            tx,
            &project,
            &req.path,
            Some(key.clone()),
            now,
            &mut mappings,
        )?;
        journal_assignments(tx, mappings, &actor, now, self.principal)?;
        Ok(Action {
            changed: true,
            seq: Some(seq),
            value: json!({"projectId":project,"root":req.path,"rootKey":key}),
            payload,
        })
    }
}

pub(crate) fn replay_attach(
    tx: &Transaction<'_>,
    seq: i64,
    value: &Value,
    now: i64,
) -> rusqlite::Result<()> {
    crate::binding::replay_root_op(tx, seq, "add_root", value, now)?;
    if let Some(binding) = value.get("binding").filter(|v| !v.is_null()) {
        crate::binding::replay_binding_op(tx, seq, "bind_root", binding)?;
    }
    Ok(())
}

pub(crate) fn disk_mismatches(conn: &Connection) -> rusqlite::Result<Vec<String>> {
    if !crate::log_schema::log_enabled(conn)? {
        return Ok(Vec::new());
    }
    let roots = conn.prepare("SELECT canonical_root FROM project_root WHERE root_key IS NOT NULL ORDER BY canonical_root")?
        .query_map([], |r| r.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
    let mut errors = Vec::new();
    for root in roots {
        let key = mapped_key(conn, &root)?.expect("selected mapped root");
        let (remotes, error) = crate::ownership::root_remotes(conn, &root)?;
        if error.is_some() {
            continue;
        }
        if mismatch(&key, &remotes) {
            errors.push(format!(
                "root_key_mismatch:{root}:{}:{}",
                key.kind, key.root_key
            ));
        }
    }
    Ok(errors)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        mutations::tests::{code, register, result, Fixture},
        shared_entry::{canonical_bytes, SharedState},
        AddRootRequest, RegisterRequest, RemoveRequest, RemoveRootRequest, SeedImportRequest,
        SeedPair, SeedPayload, SetOwnedRemotesRequest, UpgradeImplicitRequest,
    };
    use rusqlite::types::Value as Cell;
    use std::{collections::BTreeMap, fs, process::Command};

    fn enable(f: &Fixture) {
        f.store
            .apply_entry("identity_log.enable", "{}", "test", None, |tx| {
                tx.execute("UPDATE identity_log_state SET state='enabled'", [])?;
                Ok(())
            })
            .unwrap();
    }

    fn git(root: &str, args: &[&str]) {
        let out = Command::new("git")
            .arg("-C")
            .arg(root)
            .args(args)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    fn repo(f: &Fixture, name: &str, remote: &str) -> String {
        let root = f.dir(name);
        git(&root, &["init", "--quiet"]);
        git(
            &root,
            &[
                "remote",
                "add",
                "origin",
                &format!("https://github.com/{remote}.git"),
            ],
        );
        root
    }

    #[test]
    fn enumerate_lists_only_remote_keys_with_peer_presence() {
        let f = Fixture::new("enumerate-peer-repositories");
        enable(&f);
        let store = &f.store;
        store.check_store_origin(Some("local"), 1).unwrap();
        store
            .register(RegisterRequest {
                project_id: Some("pj-rootless".into()),
                name: "Notes".into(),
                ..Default::default()
            })
            .unwrap();
        store
            .db
            .with_conn_fenced(|tx| {
                tx.execute_batch(
                    "INSERT INTO project(project_id,name,created_at,updated_at) VALUES
                ('pj-peer','Peer',1,1), ('pj-label','Label',1,1);
             INSERT INTO project_root_key(project_id,kind,root_key,created_at) VALUES
                ('pj-peer','remote','cortexkit/plexus',1),
                ('pj-peer','remote','cortexkit/entorhinal',1),
                ('pj-peer','remote','cortexkit/no-checkout',1),
                ('pj-peer','remote','cortexkit/stale-local',1),
                ('pj-label','label','docs',1);
             INSERT INTO folder_presence(machine,subject_kind,subject_id,root_key) VALUES
                ('peer-a','project','pj-peer','cortexkit/plexus'),
                ('peer-b','project','pj-peer','cortexkit/plexus'),
                ('peer-b','project','pj-peer','cortexkit/entorhinal'),
                ('local','project','pj-peer','cortexkit/stale-local'),
                ('peer-a','project','pj-label','docs');",
                )
            })
            .unwrap();

        let views = store
            .enumerate(None)
            .unwrap()
            .projects
            .into_iter()
            .map(|project| (project.project_id.clone(), project))
            .collect::<BTreeMap<_, _>>();
        assert!(views["pj-peer"].roots.is_empty());
        assert!(!views["pj-peer"].rootless);
        assert_eq!(
            views["pj-peer"].shared_repositories,
            ["cortexkit/entorhinal", "cortexkit/plexus"]
        );
        assert!(views["pj-rootless"].rootless);
        for id in ["pj-rootless", "pj-label"] {
            let view = serde_json::to_value(&views[id]).unwrap();
            assert_eq!(view["sharedRepositories"], json!([]), "{id}");
        }
        assert!(matches!(
            store.resolve_remote("cortexkit", "plexus").unwrap().status,
            crate::ResolveRemoteStatus::None
        ));
    }

    #[test]
    fn enumerate_subtracts_both_local_repository_sources() {
        let f = Fixture::new("enumerate-local-coverage");
        enable(&f);
        let root = repo(&f, "partial", "Fleet/Recorded");
        register(&f, "pj-partial", root.clone());
        let local = repo(&f, "local", "Fleet/Local");
        register(&f, "pj-local", local.clone());
        for (name, url) in [
            ("other-owned", "https://github.com/Fleet/Extra.git"),
            ("unowned", "https://github.com/Fleet/OnPeer.git"),
        ] {
            git(&root, &["remote", "add", name, url]);
        }
        f.store
            .set_owned_remotes(SetOwnedRemotesRequest {
                root: root.clone(),
                remotes: Some(vec!["origin".into(), "other-owned".into()]),
                ..Default::default()
            })
            .unwrap();
        f.store
            .db
            .with_conn_fenced(|tx| {
                tx.execute_batch(
                    "INSERT INTO project_root_key(project_id,kind,root_key,created_at) VALUES
                ('pj-partial','remote','fleet/extra',1), ('pj-partial','remote','fleet/onpeer',1);
             INSERT INTO folder_presence(machine,subject_kind,subject_id,root_key) VALUES
                ('peer','project','pj-partial','fleet/recorded'),
                ('peer','project','pj-partial','fleet/extra'),
                ('peer','project','pj-partial','fleet/onpeer'),
                ('peer','project','pj-local','fleet/local');",
                )
            })
            .unwrap();

        let view = |project_id| {
            f.store
                .enumerate(None)
                .unwrap()
                .projects
                .into_iter()
                .find(|view| view.project_id == project_id)
                .unwrap()
        };
        assert_eq!(view("pj-local").roots, [local]);
        assert!(view("pj-local").shared_repositories.is_empty());
        let partial = view("pj-partial");
        assert_eq!(partial.roots, [root.as_str()]);
        assert_eq!(partial.shared_repositories, ["fleet/onpeer"]);
        assert!(matches!(
            f.store.resolve_remote("fleet", "recorded").unwrap().status,
            crate::ResolveRemoteStatus::Found { project_id, .. } if project_id == "pj-partial"
        ));
        assert!(matches!(
            f.store.resolve_remote("fleet", "onpeer").unwrap().status,
            crate::ResolveRemoteStatus::None
        ));

        fs::remove_file(Path::new(&root).join(".git/config")).unwrap();
        assert_eq!(
            view("pj-partial").shared_repositories,
            ["fleet/extra", "fleet/onpeer"],
            "only the recorded key remains covered when Git remotes cannot be read"
        );
    }

    // Compare actual cells, including cached responses, assignment tags, kind,
    // timestamps and binding epochs. Disk-dependent wire fields are not a proxy
    // for the journal or the persisted projection.
    fn cells(f: &Fixture) -> BTreeMap<String, Vec<Vec<Cell>>> {
        f.store.read(|conn| {
            let mut result = BTreeMap::new();
            let tables = conn.prepare("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' AND name<>'cortexkit_fence' ORDER BY name")?
                .query_map([], |r| r.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            for table in tables {
                let mut stmt = conn.prepare(&format!("SELECT * FROM {table}"))?;
                let count = stmt.column_count();
                let mut rows = stmt.query_map([], |r| (0..count).map(|i| r.get(i)).collect::<rusqlite::Result<Vec<Cell>>>())?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                rows.sort_by_key(|row| format!("{row:?}"));
                result.insert(table, rows);
            }
            Ok(result)
        }).unwrap()
    }

    fn lookup(f: &Fixture, project: &str, kind: &str, key: &str) -> Vec<String> {
        f.store
            .resolve_root_key(ResolveRootKeyRequest {
                project_id: project.into(),
                kind: kind.into(),
                root_key: key.into(),
            })
            .unwrap()
            .roots
    }

    fn move_request(root: &str) -> crate::MoveRootToNewProjectRequest {
        crate::MoveRootToNewProjectRequest {
            from_project_id: "pj-P".into(),
            root: root.into(),
            name: "Separated".into(),
            actor: Some("operator".into()),
        }
    }

    #[test]
    fn move_root_to_new_project_transfers_key_resets_authority_and_rebuilds_identically() {
        let f = Fixture::new("move-root");
        enable(&f);
        let kept = repo(&f, "kept", "move/kept");
        let root = repo(&f, "moved", "move/separated");
        register(&f, "pj-P", kept.clone());
        f.store
            .add_root(AddRootRequest {
                project_id: "pj-P".into(),
                root: root.clone(),
                ..Default::default()
            })
            .unwrap();
        f.store
            .assign_workspace(crate::AssignWorkspaceRequest {
                project_id: "pj-P".into(),
                workspace_id: "W".into(),
                ..Default::default()
            })
            .unwrap();
        f.store.bind_root(&root, "test").unwrap();
        f.store.approve_root(&root, "test").unwrap();
        let head = f.store.generation().unwrap();
        let changes_before = f.store.agent_changes(head, Some(100)).unwrap();
        let moved = result(
            &f.store
                .move_root_to_new_project(move_request(&root))
                .unwrap(),
        );
        let id = moved["projectId"].as_str().unwrap();
        assert_eq!(
            id,
            crate::mutations::mint("register1", "Separated", std::slice::from_ref(&root))
        );
        assert_eq!(moved["fromProjectId"], "pj-P");
        assert_eq!(moved["name"], "Separated");
        assert_eq!(moved["root"], root);
        assert_eq!(
            moved["rootKey"],
            json!({"kind":"remote","rootKey":"move/separated"})
        );
        assert_eq!(moved["generation"], head + 4);
        assert_eq!(f.store.resolve(&kept).unwrap().project_id, "pj-P");
        assert_eq!(f.store.root_count("pj-P").unwrap(), 1);
        let resolved = f.store.resolve(&root).unwrap();
        assert_eq!(resolved.project_id, id);
        assert!(resolved.workspace_id.is_none());
        let record = &resolved.root_fields.unwrap().root_records[0];
        assert_eq!(record.approval.state, "unapproved");
        assert!(record.registration_epoch.is_none());
        assert!(lookup(&f, "pj-P", "remote", "move/separated").is_empty());
        assert_eq!(
            lookup(&f, id, "remote", "move/separated"),
            vec![root.clone()]
        );
        f.store.read(|conn| {
            assert_eq!(conn.query_row("SELECT COUNT(*) FROM project_root_key WHERE project_id='pj-P' AND root_key='move/separated'", [], |r| r.get::<_, i64>(0))?, 0);
            Ok(())
        }).unwrap();
        let journal = f.store.journal_tail(head, 100).unwrap();
        assert_eq!(
            journal
                .entries
                .iter()
                .map(|e| e.op.as_str())
                .collect::<Vec<_>>(),
            [
                "remove_root",
                "root_key.release",
                "register",
                "root_key.assign"
            ]
        );
        assert_eq!(
            serde_json::from_str::<Value>(&journal.entries[1].payload_json).unwrap(),
            json!({"project_id":"pj-P","kind":"remote","root_key":"move/separated"})
        );
        assert!(!crate::agent::IDENTITY_CHANGE_OPS.contains(&"root_key.release"));
        let changes_after = f.store.agent_changes(head, Some(100)).unwrap();
        assert_eq!(
            serde_json::to_vec(&changes_before.entries).unwrap(),
            serde_json::to_vec(&changes_after.entries).unwrap()
        );
        assert_eq!(changes_before.cursor, head);
        assert_eq!(changes_after.cursor, head + 4);
        assert_eq!(changes_after.generation, head + 4);
        assert!(f.store.verify().unwrap().ok);
        let before = cells(&f);
        assert!(f.store.rebuild().unwrap().replay.ok);
        assert_eq!(before, cells(&f));
    }

    #[test]
    fn move_root_to_new_project_refusals_write_no_cells_or_generation() {
        for enabled in [false, true] {
            let f = Fixture::new("move-refusals");
            if enabled {
                enable(&f);
            }
            let root = repo(&f, "only", "move/same");
            let foreign = repo(&f, "foreign", "move/foreign");
            let missing = f.dir("unregistered");
            register(&f, "pj-P", root.clone());
            register(&f, "pj-Q", foreign.clone());
            for (path, expected) in [
                (&root, "last_root"),
                (&missing, "not_found"),
                (&foreign, "root_conflict"),
            ] {
                let before = cells(&f);
                let generation = f.store.generation().unwrap();
                code(
                    f.store
                        .move_root_to_new_project(move_request(path))
                        .unwrap_err(),
                    expected,
                );
                assert_eq!(before, cells(&f));
                assert_eq!(generation, f.store.generation().unwrap());
            }
            if enabled {
                let clone = repo(&f, "clone", "move/same");
                f.store
                    .add_root(AddRootRequest {
                        project_id: "pj-P".into(),
                        root: clone.clone(),
                        ..Default::default()
                    })
                    .unwrap();
                let before = cells(&f);
                let generation = f.store.generation().unwrap();
                let error = f
                    .store
                    .move_root_to_new_project(move_request(&root))
                    .unwrap_err();
                assert!(error.to_string().contains(&clone));
                code(error, "root_key_in_use");
                assert_eq!(before, cells(&f));
                assert_eq!(generation, f.store.generation().unwrap());
            }
        }
    }

    #[test]
    fn move_root_to_new_project_preserves_labels_and_unkeyed_roots() {
        for enabled in [false, true] {
            let f = Fixture::new("move-labels");
            if enabled {
                enable(&f);
            }
            register(&f, "pj-P", f.dir("kept"));
            let root = f.dir("moved");
            f.store
                .add_root(AddRootRequest {
                    project_id: "pj-P".into(),
                    root: root.clone(),
                    label: Some("operator-key".into()),
                    ..Default::default()
                })
                .unwrap();
            let moved = result(
                &f.store
                    .move_root_to_new_project(move_request(&root))
                    .unwrap(),
            );
            if enabled {
                assert_eq!(
                    moved["rootKey"],
                    json!({"kind":"label","rootKey":"operator-key"})
                );
            } else {
                assert!(moved["rootKey"].is_null());
            }
            assert!(f.store.verify().unwrap().ok);
            let before = cells(&f);
            assert!(f.store.rebuild().unwrap().replay.ok);
            assert_eq!(before, cells(&f));
        }
    }

    #[test]
    fn attach_preview_is_read_only_and_matches_the_written_remote_or_label_key() {
        let f = Fixture::new("attach-preview");
        let original = repo(&f, "original", "preview/remote");
        let clone = repo(&f, "clone", "preview/remote");
        let labelled = f.dir("labelled");
        let label_clone = f.dir("label-clone");
        let disabled = cells(&f);
        code(
            f.store
                .preview_attach_root(AttachRootRequest {
                    path: clone.clone(),
                    ..Default::default()
                })
                .unwrap_err(),
            "identity_log_disabled",
        );
        assert_eq!(disabled, cells(&f));
        enable(&f);
        register(&f, "pj-remote-project", original);
        f.store
            .register(RegisterRequest {
                project_id: Some("pj-label-project".into()),
                name: "Label".into(),
                roots: vec![labelled],
                label: Some("preview/remote".into()),
                ..Default::default()
            })
            .unwrap();
        for (path, project, kind, label) in [
            (clone, "pj-remote-project", "remote", None),
            (
                label_clone,
                "pj-label-project",
                "label",
                Some("preview/remote"),
            ),
        ] {
            let req = AttachRootRequest {
                path: path.clone(),
                project_id: Some(project.into()),
                label: label.map(str::to_string),
                ..Default::default()
            };
            let before = cells(&f);
            let head = f.store.generation().unwrap();
            let preview = f.store.preview_attach_root(req.clone()).unwrap();
            assert_eq!(
                preview,
                AttachRootPreview {
                    project_id: project.into(),
                    root: path.clone(),
                    root_key: RootKey {
                        kind: kind.into(),
                        root_key: "preview/remote".into()
                    },
                }
            );
            assert_eq!(
                before,
                cells(&f),
                "preview must leave every database cell unchanged"
            );
            assert_eq!(head, f.store.generation().unwrap());
            assert!(
                !std::path::Path::new(&path)
                    .join(".git")
                    .join(crate::INCARNATION_FILE)
                    .exists(),
                "preview must not mint a binding token"
            );
            let written = result(&f.store.attach_root(req).unwrap());
            assert_eq!(written["projectId"], preview.project_id);
            assert_eq!(written["root"], preview.root);
            assert_eq!(
                written["rootKey"],
                serde_json::to_value(preview.root_key).unwrap()
            );
            assert!(f.store.generation().unwrap() > head);
        }
    }

    #[test]
    fn identity_log_status_reads_durable_progress_and_pending_count_without_writing() {
        let f = Fixture::new("log-status");
        assert_eq!(
            f.store.identity_log_status().unwrap(),
            crate::IdentityLogStatus {
                state: "disabled".into(),
                last_applied_position: 0,
                last_seen_head: 0,
                pending_write_count: 0,
            }
        );
        for (index, state) in ["enabling", "joining", "enabled"].into_iter().enumerate() {
            let applied = (index + 1) as i64;
            f.store.apply_entry("test.progress", "{}", "test", None, |tx| {
                tx.execute("UPDATE identity_log_state SET state=?1,last_applied_position=?2,last_seen_head=?3 WHERE id=1", params![state, applied, applied + 3])?;
                tx.execute("INSERT INTO pending_entry(entry_id,expected_head) VALUES(?1,?2)", params![format!("pending-{index}"), applied])?;
                Ok(())
            }).unwrap();
            let before = cells(&f);
            assert_eq!(
                f.store.identity_log_status().unwrap(),
                crate::IdentityLogStatus {
                    state: state.into(),
                    last_applied_position: applied,
                    last_seen_head: applied + 3,
                    pending_write_count: applied,
                }
            );
            assert_eq!(before, cells(&f));
        }
    }

    fn assignment_rows(f: &Fixture) -> Vec<Value> {
        f.store.read(|conn| conn.prepare("SELECT payload_json FROM registry_journal WHERE op='root_key.assign' ORDER BY seq")?
            .query_map([], |r| r.get::<_, String>(0))?.map(|r| Ok(serde_json::from_str(&r?).unwrap())).collect()).unwrap()
    }

    fn assert_assignment(f: &Fixture, root: &str, key: &str) {
        assert!(assignment_rows(f).iter().any(|row| row
            == &json!({"mappings":[{"canonical_root":root,"kind":"remote","root_key":key}]})));
        f.store.read(|conn| {
            assert_eq!(conn.query_row("SELECT COUNT(*) FROM registry_journal WHERE op='root_key.assign' AND (stream<>'local' OR origin<>'here' OR request_key IS NOT NULL OR entry IS NOT NULL)", [], |r| r.get::<_, i64>(0))?, 0);
            Ok(())
        }).unwrap();
    }

    fn rebuild_without_config(f: &Fixture, roots: &[&str]) {
        let before = cells(f);
        for root in roots {
            fs::remove_file(std::path::Path::new(root).join(".git/config")).unwrap();
        }
        // Verify may report a current remote mismatch, but replay itself must be
        // clean, and rebuilding must preserve every stored cell without git.
        assert!(f.store.verify().unwrap().replay.ok);
        assert!(f.store.rebuild().unwrap().replay.ok);
        assert_eq!(before, cells(f));
    }

    fn share(source: &Fixture, target: &Fixture) {
        let image = source
            .store
            .read(|conn| Ok(SharedState::capture(conn)?.snapshot(vec![])))
            .unwrap();
        let bytes = canonical_bytes(&image);
        target.store.apply_entry("shared.snapshot", "{}", "test", None, |tx| {
            image.apply(tx, 0)?;
            tx.execute("UPDATE registry_journal SET stream='shared',origin='log',entry=?1 WHERE seq=(SELECT MAX(seq) FROM registry_journal)", [&bytes])?;
            Ok(())
        }).unwrap();
    }

    fn insert(f: &Fixture, op: &str, root: &str) -> Result<Vec<u8>, RegistryError> {
        match op {
            "register" => f.store.register(RegisterRequest {
                project_id: Some("pj-new".into()),
                name: "pj-new".into(),
                roots: vec![root.into()],
                request_key: Some("write".into()),
                ..Default::default()
            }),
            "add_root" => f.store.add_root(AddRootRequest {
                project_id: "pj-new".into(),
                root: root.into(),
                ..Default::default()
            }),
            "upgrade_implicit" => f.store.upgrade_implicit(UpgradeImplicitRequest {
                project_id: Some("pj-new".into()),
                name: "pj-new".into(),
                implicit_id: crate::implicit_project_id(root),
                roots: vec![root.into()],
                request_key: Some("write".into()),
                ..Default::default()
            }),
            "seed_import" => f.store.with_principal("entorhinal").seed_import_at_against(
                SeedImportRequest {
                    source: "mc".into(),
                    request_key: Some("write".into()),
                    exclude_home_scoped: false,
                    payload: SeedPayload {
                        pairs: vec![SeedPair {
                            canonical_root: root.into(),
                            mc_identity: "git:new".into(),
                            ..Default::default()
                        }],
                        ..Default::default()
                    },
                    ..Default::default()
                },
                10,
                crate::SeedHomes::default(),
            ),
            _ => unreachable!(),
        }
    }

    fn root_inserter(op: &str) {
        let f = Fixture::new(op);
        enable(&f);
        if op == "add_root" {
            register(&f, "pj-new", f.dir("original"));
        }
        let root = repo(&f, "checkout", "owned/new");
        let reply = insert(&f, op, &root).unwrap();
        let project = f.store.resolve(&root).unwrap().project_id;
        assert_eq!(
            lookup(&f, &project, "remote", "owned/new"),
            vec![root.clone()]
        );
        assert_assignment(&f, &root, "owned/new");
        assert_eq!(result(&reply)["generation"], f.store.generation().unwrap());
        rebuild_without_config(&f, &[&root]);

        let owner = Fixture::new(&format!("{op}-owner"));
        enable(&owner);
        register(&owner, "pj-owner", repo(&owner, "original", "taken/key"));
        let loser = Fixture::new(&format!("{op}-loser"));
        enable(&loser);
        share(&owner, &loser);
        if op == "add_root" {
            register(&loser, "pj-new", loser.dir("local"));
        }
        let conflicting = repo(&loser, "conflicting", "taken/key");
        let before = cells(&loser);
        let error = insert(&loser, op, &conflicting).unwrap_err();
        assert!(
            error.to_string().contains("pj-owner")
                && error.to_string().contains("taken/key")
                && error.to_string().contains("attach_root")
        );
        code(error, "root_key_exists");
        assert_eq!(before, cells(&loser));
    }

    #[test]
    fn key_choice_uses_owned_minimum_then_label_then_none() {
        let remote = |name: &str, owner: &str, repo: &str, owned| GitRemote {
            name: name.into(),
            owner: owner.into(),
            repo: repo.into(),
            owned,
        };
        let remotes = vec![
            remote("origin", "Z", "Z", true),
            remote("upstream", "0", "0", false),
            remote("other", "A", "A", true),
        ];
        assert_eq!(
            choose(&remotes[..1], Some("ignored")),
            Some(RootKey {
                kind: "remote".into(),
                root_key: "z/z".into()
            })
        );
        assert_eq!(
            choose(&remotes, Some("ignored")),
            Some(RootKey {
                kind: "remote".into(),
                root_key: "a/a".into()
            })
        );
        assert_eq!(
            choose(&remotes[1..2], Some("a/a")),
            Some(RootKey {
                kind: "label".into(),
                root_key: "a/a".into()
            })
        );
        assert_eq!(choose(&[], None), None);
    }

    #[test]
    fn register_assigns_and_refuses_shared_remote_conflicts() {
        root_inserter("register");
    }
    #[test]
    fn add_root_assigns_and_refuses_shared_remote_conflicts() {
        root_inserter("add_root");
    }

    #[test]
    fn refresh_root_key_fills_in_place_preserving_approval_and_replays() {
        let f = Fixture::new("refresh-root-key");
        enable(&f);
        register(&f, "pj-P", f.dir("original"));
        let root = f.dir("checkout");
        git(&root, &["init", "--quiet"]);
        f.store
            .add_root(AddRootRequest {
                project_id: "pj-P".into(),
                root: root.clone(),
                ..Default::default()
            })
            .unwrap();
        f.store.bind_unbound_roots("test").unwrap();
        f.store.approve_root(&root, "test").unwrap();
        let before = cells(&f);
        let record = f
            .store
            .trust(&root)
            .unwrap()
            .root_fields
            .unwrap()
            .root_records
            .remove(0);
        assert!(record.root_key.is_none());
        assert!(record.registration_epoch.is_some());
        assert_eq!(record.approval.state, "approved");
        assert_eq!(before["root_approval"].len(), 1);
        let token = fs::read(Path::new(&root).join(".git/cortexkit-root-incarnation")).unwrap();
        let generation = f.store.generation().unwrap();

        git(
            &root,
            &["remote", "add", "origin", "git@github.com:o/r.git"],
        );
        let reply = result(
            &f.store
                .refresh_root_key(RefreshRootKeyRequest {
                    root: format!("{root}/."),
                })
                .unwrap(),
        );
        assert_eq!(reply["noop"], false);
        assert_eq!(reply["projectId"], "pj-P");
        assert_eq!(reply["rootKey"], json!({"kind":"remote","rootKey":"o/r"}));
        assert_eq!(lookup(&f, "pj-P", "remote", "o/r"), vec![root.clone()]);
        assert_eq!(f.store.generation().unwrap(), generation + 1);
        assert_eq!(
            assignment_rows(&f),
            vec![json!({"mappings":[{
                "canonical_root":root,"kind":"remote","root_key":"o/r"
            }]})]
        );
        let after = cells(&f);
        for table in [
            "root_binding",
            "root_approval",
            "retired_binding",
            "derived_root_parent",
        ] {
            assert_eq!(before[table], after[table], "{table} must survive refresh");
        }
        let refreshed = f
            .store
            .trust(&root)
            .unwrap()
            .root_fields
            .unwrap()
            .root_records
            .remove(0);
        assert_eq!(record.registration_epoch, refreshed.registration_epoch);
        assert_eq!(refreshed.approval.state, "approved");
        assert_eq!(
            token,
            fs::read(Path::new(&root).join(".git/cortexkit-root-incarnation")).unwrap()
        );

        let reply = result(
            &f.store
                .refresh_root_key(RefreshRootKeyRequest { root: root.clone() })
                .unwrap(),
        );
        assert_eq!(reply["noop"], true);
        assert_eq!(reply["projectId"], "pj-P");
        assert_eq!(reply["rootKey"]["rootKey"], "o/r");
        assert_eq!(after, cells(&f));
        assert!(f.store.verify().unwrap().ok);
        assert!(f.store.rebuild().unwrap().replay.ok);
        assert_eq!(after, cells(&f));
    }

    #[test]
    fn refresh_root_key_refusals_leave_every_cell_unchanged() {
        let f = Fixture::new("refresh-refusals");
        let root = f.dir("root");
        git(&root, &["init", "--quiet"]);
        register(&f, "pj-P", root.clone());
        let refuse = |root: &str, expected: &str| {
            let before = cells(&f);
            code(
                f.store
                    .refresh_root_key(RefreshRootKeyRequest { root: root.into() })
                    .unwrap_err(),
                expected,
            );
            assert_eq!(before, cells(&f));
        };
        refuse(&root, "identity_log_disabled");
        enable(&f);
        refuse(&f.dir("unregistered"), "not_found");
        refuse(&root, "root_key_unavailable");
        git(
            &root,
            &["remote", "add", "origin", "https://example.com/o/r.git"],
        );
        refuse(&root, "root_key_unavailable");
        register(&f, "pj-owner", repo(&f, "pj-owner", "taken/key"));
        git(
            &root,
            &[
                "remote",
                "set-url",
                "origin",
                "git@github.com:taken/key.git",
            ],
        );
        refuse(&root, "root_key_exists");
        let config = Path::new(&root).join(".git/config");
        fs::remove_file(&config).unwrap();
        fs::create_dir(&config).unwrap();
        refuse(&root, "remotes_unreadable");

        let keyed = repo(&f, "pj-keyed", "original/key");
        register(&f, "pj-keyed", keyed.clone());
        git(
            &keyed,
            &[
                "remote",
                "set-url",
                "origin",
                "git@github.com:changed/key.git",
            ],
        );
        refuse(&keyed, "root_key_present");
        assert!(serde_json::from_value::<RefreshRootKeyRequest>(json!({
            "root":root,"requestKey":"unsupported"
        }))
        .is_err());
    }

    #[test]
    fn refresh_root_key_refactor_keeps_add_root_remote_assignment_policy() {
        for enabled in [false, true] {
            let f = Fixture::new("refresh-add-root-policy");
            if enabled {
                enable(&f);
            }
            register(&f, "pj-P", f.dir("original"));
            let root = repo(&f, "added", "o/r");
            let add = || {
                f.store
                    .add_root(AddRootRequest {
                        project_id: "pj-P".into(),
                        root: root.clone(),
                        ..Default::default()
                    })
                    .unwrap()
            };
            assert_eq!(result(&add())["noop"], false);
            let key = f.store.read(|conn| mapped_key(conn, &root)).unwrap();
            assert_eq!(
                key,
                enabled.then(|| RootKey {
                    kind: "remote".into(),
                    root_key: "o/r".into()
                })
            );
            git(
                &root,
                &[
                    "remote",
                    "set-url",
                    "origin",
                    "git@github.com:changed/key.git",
                ],
            );
            let before = cells(&f);
            assert_eq!(result(&add())["noop"], true);
            assert_eq!(before, cells(&f));
        }
    }
    #[test]
    fn upgrade_implicit_assigns_and_refuses_shared_remote_conflicts() {
        root_inserter("upgrade_implicit");
    }
    #[test]
    fn seed_import_assigns_and_refuses_shared_remote_conflicts() {
        root_inserter("seed_import");
    }

    #[test]
    fn kind_and_text_distinguish_labels_and_remotes_through_rebuild() {
        let f = Fixture::new("typed-keys");
        enable(&f);
        let z = repo(&f, "z-clone", "equal/text");
        let a = repo(&f, "a-clone", "equal/text");
        register(&f, "pj-P", z.clone());
        f.store
            .add_root(AddRootRequest {
                project_id: "pj-P".into(),
                root: a.clone(),
                ..Default::default()
            })
            .unwrap();
        let labeled = f.dir("label");
        f.store
            .add_root(AddRootRequest {
                project_id: "pj-P".into(),
                root: labeled.clone(),
                label: Some("equal/text".into()),
                ..Default::default()
            })
            .unwrap();
        let unlabeled = f.dir("local-only");
        f.store
            .add_root(AddRootRequest {
                project_id: "pj-P".into(),
                root: unlabeled.clone(),
                ..Default::default()
            })
            .unwrap();
        f.store
            .register(RegisterRequest {
                project_id: Some("pj-Q".into()),
                name: "pj-Q".into(),
                roots: vec![f.dir("other-label")],
                label: Some("equal/text".into()),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(
            lookup(&f, "pj-P", "remote", "equal/text"),
            vec![a.clone(), z.clone()]
        );
        assert_eq!(
            lookup(&f, "pj-P", "label", "equal/text"),
            vec![labeled.clone()]
        );
        assert_eq!(
            lookup(&f, "pj-P", "remote", "missing"),
            Vec::<String>::new()
        );
        assert!(f
            .store
            .read(|conn| mapped_key(conn, &unlabeled))
            .unwrap()
            .is_none());
        rebuild_without_config(&f, &[&a, &z]);
        assert_eq!(lookup(&f, "pj-P", "remote", "equal/text"), vec![a, z]);
        assert_eq!(lookup(&f, "pj-P", "label", "equal/text"), vec![labeled]);
    }

    #[test]
    fn local_key_columns_require_a_valid_kind_and_paired_text() {
        let f = Fixture::new("paired-key-columns");
        register(&f, "pj-P", f.dir("root"));
        let before = cells(&f);
        for sql in [
            "UPDATE project_root SET root_key='only-text'",
            "UPDATE project_root SET root_key_kind='label'",
            "UPDATE project_root SET root_key_kind='bogus',root_key='text'",
        ] {
            assert!(
                f.store
                    .db
                    .with_conn_fenced(|tx| tx.execute(sql, []))
                    .is_err(),
                "{sql}"
            );
            assert_eq!(before, cells(&f));
        }
    }

    #[test]
    fn attach_uses_existing_keys_never_mints_and_starts_unapproved() {
        let a = Fixture::new("attach-source");
        enable(&a);
        register(&a, "pj-P", repo(&a, "root", "attach/key"));
        a.store
            .register(RegisterRequest {
                project_id: Some("pj-P".into()),
                name: "pj-P".into(),
                roots: vec![a.dir("label")],
                label: Some("operator-label".into()),
                ..Default::default()
            })
            .unwrap();
        let b = Fixture::new("attach-target");
        enable(&b);
        share(&a, &b);
        let clone = repo(&b, "clone", "attach/key");
        let before = cells(&b);
        code(
            b.store
                .attach_root(AttachRootRequest {
                    path: clone.clone(),
                    project_id: Some("wrong".into()),
                    ..Default::default()
                })
                .unwrap_err(),
            "root_key_conflict",
        );
        assert_eq!(before, cells(&b));
        let reply = b
            .store
            .attach_root(AttachRootRequest {
                path: clone.clone(),
                request_key: Some("attach".into()),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(result(&reply)["projectId"], "pj-P");
        assert_eq!(
            result(&reply)["rootKey"],
            json!({"kind":"remote","rootKey":"attach/key"})
        );
        let records = b
            .store
            .trust(&clone)
            .unwrap()
            .root_fields
            .unwrap()
            .root_records;
        assert_eq!(records[0].identity, "bound");
        assert_eq!(records[0].approval.state, "unapproved");
        assert!(records[0].registration_epoch.is_some());
        assert_assignment(&b, &clone, "attach/key");
        assert_eq!(
            lookup(&b, "pj-P", "remote", "attach/key"),
            vec![clone.clone()]
        );
        let label_root = b.dir("label-checkout");
        b.store
            .attach_root(AttachRootRequest {
                path: label_root.clone(),
                project_id: Some("pj-P".into()),
                label: Some("operator-label".into()),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(
            lookup(&b, "pj-P", "label", "operator-label"),
            vec![label_root]
        );
        let unknown = repo(&b, "unknown", "not/registered");
        let no_key = b.dir("no-key");
        for req in [
            AttachRootRequest {
                path: unknown,
                ..Default::default()
            },
            AttachRootRequest {
                path: no_key.clone(),
                ..Default::default()
            },
            AttachRootRequest {
                path: no_key,
                project_id: Some("pj-P".into()),
                label: Some("missing".into()),
                ..Default::default()
            },
        ] {
            let before = cells(&b);
            code(b.store.attach_root(req).unwrap_err(), "root_key_not_found");
            assert_eq!(before, cells(&b));
        }
        let before = cells(&b);
        assert_eq!(
            b.store
                .attach_root(AttachRootRequest {
                    path: clone.clone(),
                    request_key: Some("attach".into()),
                    ..Default::default()
                })
                .unwrap(),
            reply
        );
        assert_eq!(before, cells(&b));
        rebuild_without_config(&b, &[&clone]);
    }

    #[test]
    fn never_enabled_key_ops_refuse_all_inputs_without_journal_or_projection_writes() {
        let f = Fixture::new("disabled-root-keys");
        let remote = repo(&f, "remote", "disabled/key");
        register(&f, "pj-P", remote.clone());
        let label = f.dir("label");
        f.store
            .register(RegisterRequest {
                project_id: Some("pj-Q".into()),
                name: "pj-Q".into(),
                roots: vec![label.clone()],
                label: Some("operator".into()),
                ..Default::default()
            })
            .unwrap();
        let before = cells(&f);
        for (path, project, kind, root_key) in [
            (&remote, "pj-P", "remote", "disabled/key"),
            (&label, "pj-Q", "label", "operator"),
            (
                &f.root.join("missing").to_string_lossy().into_owned(),
                "missing",
                "remote",
                "absent/key",
            ),
        ] {
            code(
                f.store
                    .resolve_root_key(ResolveRootKeyRequest {
                        project_id: project.into(),
                        kind: kind.into(),
                        root_key: root_key.into(),
                    })
                    .unwrap_err(),
                "identity_log_disabled",
            );
            code(
                f.store
                    .attach_root(AttachRootRequest {
                        path: path.clone(),
                        project_id: Some(project.into()),
                        label: Some(root_key.into()),
                        ..Default::default()
                    })
                    .unwrap_err(),
                "identity_log_disabled",
            );
            assert_eq!(before, cells(&f));
        }
        assert!(assignment_rows(&f).is_empty());
        assert!(f.store.verify().unwrap().ok);
        assert!(f.store.rebuild().unwrap().replay.ok);
        assert_eq!(before, cells(&f));
    }

    #[test]
    fn minted_ids_refuse_remote_projects_only_when_enabled() {
        for op in ["register", "upgrade_implicit"] {
            for enabled in [false, true] {
                let a = Fixture::new("mint-source");
                let b = Fixture::new("mint-target");
                if enabled {
                    enable(&a);
                    enable(&b);
                }
                let root = repo(&a, "same-path", "first/repository");
                let write = |store: &RegistryStore| match op {
                    "register" => store.register(RegisterRequest {
                        name: "same name".into(),
                        roots: vec![root.clone()],
                        ..Default::default()
                    }),
                    _ => store.upgrade_implicit(UpgradeImplicitRequest {
                        name: "same name".into(),
                        roots: vec![root.clone()],
                        implicit_id: crate::implicit_project_id(&root),
                        ..Default::default()
                    }),
                };
                let id = result(&write(&a.store).unwrap())["projectId"]
                    .as_str()
                    .unwrap()
                    .to_owned();
                share(&a, &b);
                git(
                    &root,
                    &[
                        "remote",
                        "set-url",
                        "origin",
                        "https://github.com/second/repository.git",
                    ],
                );
                let before = cells(&b);
                if enabled {
                    let error = write(&b.store).unwrap_err();
                    assert!(error.to_string().contains(&id));
                    code(error, "project_id_occupied");
                    assert_eq!(before, cells(&b));
                    assert!(lookup(&b, &id, "remote", "second/repository").is_empty());
                } else {
                    assert_eq!(result(&write(&b.store).unwrap())["projectId"], id);
                    assert_eq!(b.store.resolve(&root).unwrap().project_id, id);
                }
            }
        }
    }

    #[test]
    fn last_local_root_removal_preserves_shared_identity_only_when_enabled() {
        for enabled in [false, true] {
            let f = Fixture::new("last-root");
            if enabled {
                enable(&f);
            }
            let root = repo(&f, "root", "last/key");
            register(&f, "pj-P", root.clone());
            let before = cells(&f);
            let removal = f.store.remove_root(RemoveRootRequest {
                project_id: "pj-P".into(),
                root: root.clone(),
                ..Default::default()
            });
            if enabled {
                removal.unwrap();
                assert!(lookup(&f, "pj-P", "remote", "last/key").is_empty());
                assert_eq!(
                    f.store
                        .read(|conn| conn.query_row(
                            "SELECT COUNT(*) FROM project_root_key WHERE project_id='pj-P'",
                            [],
                            |r| r.get::<_, i64>(0)
                        ))
                        .unwrap(),
                    1
                );
                assert_eq!(f.store.resolve_project_id("pj-P").unwrap().via, "current");
                assert!(f.store.verify().unwrap().ok);
                let after = cells(&f);
                assert!(f.store.rebuild().unwrap().replay.ok);
                assert_eq!(after, cells(&f));
            } else {
                code(removal.unwrap_err(), "last_root");
                assert_eq!(before, cells(&f));
            }
        }
    }

    #[test]
    fn changed_owned_remotes_report_mismatch_without_rekeying() {
        let f = Fixture::new("stable-root-key");
        enable(&f);
        let root = repo(&f, "root", "original/key");
        git(
            &root,
            &[
                "remote",
                "add",
                "other",
                "https://github.com/changed/key.git",
            ],
        );
        register(&f, "pj-P", root.clone());
        assert!(f.store.verify().unwrap().ok);
        f.store
            .set_owned_remotes(SetOwnedRemotesRequest {
                root: root.clone(),
                remotes: Some(vec!["other".into()]),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(
            lookup(&f, "pj-P", "remote", "original/key"),
            vec![root.clone()]
        );
        assert!(lookup(&f, "pj-P", "remote", "changed/key").is_empty());
        let records = f
            .store
            .trust(&root)
            .unwrap()
            .root_fields
            .unwrap()
            .root_records;
        assert_eq!(
            records[0].root_key.as_ref().unwrap().root_key,
            "original/key"
        );
        assert_eq!(records[0].root_key_mismatch, Some(true));
        let verify = f.store.verify().unwrap();
        assert!(!verify.ok && verify.replay.ok);
        assert!(verify
            .mismatches
            .iter()
            .any(|m| m.starts_with("root_key_mismatch:")));
        let before = cells(&f);
        f.store.rebuild().unwrap();
        assert_eq!(before, cells(&f));
    }

    #[test]
    fn secondary_remote_does_not_reserve_a_shared_key() {
        let a = Fixture::new("secondary-source");
        let root = repo(&a, "root", "z/z");
        git(
            &root,
            &["remote", "add", "other", "https://github.com/a/a.git"],
        );
        register(&a, "pj-P", root.clone());
        a.store
            .set_owned_remotes(SetOwnedRemotesRequest {
                root: root.clone(),
                remotes: Some(vec!["origin".into(), "other".into()]),
                ..Default::default()
            })
            .unwrap();
        enable(&a);
        // Install a recorded backfill for an existing root with two owned
        // remotes. A shared snapshot carries only its chosen key, not the
        // checkout's secondary remotes or any of its local paths.
        a.store.apply_entry("root_key.backfill", &json!({"mappings":[{"canonical_root":root,"kind":"remote","root_key":"a/a"}]}).to_string(), "test", None, |tx| {
            tx.execute("INSERT INTO project_root_key VALUES('pj-P','remote','a/a',1)", [])?;
            crate::shared_entry::replay_root_keys(tx, json!({"mappings":[{"canonical_root":root,"kind":"remote","root_key":"a/a"}]}))?;
            Ok(())
        }).unwrap();
        assert_eq!(
            choose(
                &a.store
                    .read(|conn| crate::ownership::root_remotes(conn, &root))
                    .unwrap()
                    .0,
                None
            )
            .unwrap()
            .root_key,
            "a/a"
        );
        let b = Fixture::new("secondary-target");
        enable(&b);
        share(&a, &b);
        let secondary = repo(&b, "root", "z/z");
        register(&b, "pj-Q", secondary.clone());
        assert_eq!(lookup(&b, "pj-Q", "remote", "z/z"), vec![secondary]);
        assert_eq!(
            b.store
                .read(
                    |conn| conn.query_row("SELECT COUNT(*) FROM project_root_key", [], |r| r
                        .get::<_, i64>(0))
                )
                .unwrap(),
            2
        );
    }

    #[test]
    fn successor_moves_remote_keys_and_collapses_duplicate_labels() {
        let f = Fixture::new("successor-keys");
        enable(&f);
        let source = repo(&f, "source", "source/key");
        let target = repo(&f, "target", "target/key");
        register(&f, "pj-P", source.clone());
        register(&f, "pj-Q", target.clone());
        let source_label = f.dir("source-label");
        let target_label = f.dir("target-label");
        for (project, root) in [("pj-P", &source_label), ("pj-Q", &target_label)] {
            f.store
                .add_root(AddRootRequest {
                    project_id: project.into(),
                    root: root.clone(),
                    label: Some("same-label".into()),
                    ..Default::default()
                })
                .unwrap();
        }
        f.store
            .remove(RemoveRequest {
                project_id: Some("pj-P".into()),
                successor_project_id: Some("pj-Q".into()),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(
            lookup(&f, "pj-Q", "remote", "source/key"),
            vec![source.clone()]
        );
        assert_eq!(
            lookup(&f, "pj-Q", "remote", "target/key"),
            vec![target.clone()]
        );
        assert_eq!(
            lookup(&f, "pj-Q", "label", "same-label"),
            vec![source_label, target_label]
        );
        assert_eq!(
            f.store
                .read(|conn| conn.query_row(
                    "SELECT COUNT(*) FROM project_root_key WHERE project_id='pj-Q' AND kind='label'",
                    [],
                    |r| r.get::<_, i64>(0)
                ))
                .unwrap(),
            1
        );
        assert!(lookup(&f, "pj-P", "remote", "source/key").is_empty());
        rebuild_without_config(&f, &[&source, &target]);
    }
}
