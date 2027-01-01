//! Synchronous SQLite helpers for previewing hub writes and completing their
//! local follow-up writes when the hub entry lands.

use super::{cached, domain};
use crate::folder_approval::HubFolderApprovals;
use crate::mutations::root_conflict;
use crate::{RegistryError, RegistryStore};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub(crate) const HUB_LOCAL: &str = "hub.local_write";

/// Migration 27.
///
/// `pending_entry.continuation` keeps this machine's own half of a legacy
/// shared write whose append may have reached the log: the request key, the
/// digest of its arguments and the reply the rolled-back local transaction
/// would have stored. When catch-up later applies that same entry, the reply is
/// saved under the request key, so a retry with the same key gets the original
/// success instead of a conflict with its own earlier write. None of it is
/// ever part of the shared entry.
///
/// The partial indexes keep session retention, identity change feeds, agent
/// cutover checks, and open attempt recovery from scanning unrelated rows.
/// SQLite uses a partial index only when the query repeats its condition: the identity op
/// list must match `IDENTITY_CHANGE_OPS`, and a check for the one-time
/// `agent.cutover` journal entry (written when this store took over agent
/// identity) must test `op='agent.cutover'` literally, not through a bound
/// parameter.
/// The move history index serves an agent's moves in display order.
pub(crate) const V27_LEGACY_REPLY_AND_QUERY_INDEXES: &str = r#"
ALTER TABLE pending_entry ADD COLUMN continuation TEXT NULL;
CREATE INDEX session_binding_ended
    ON session_binding(ended_at_ms) WHERE ended_at_ms IS NOT NULL;
CREATE INDEX registry_journal_identity
    ON registry_journal(seq)
    WHERE op IN ('agent.create','agent.rename','agent.update_tag','agent.set_labels',
                 'agent.set_avatar','agent.set_github_identity','agent.dispose',
                 'agent.merge','agent.import','agent.set_namespace');

-- Keep signed membership candidates even when the local roster cannot verify
-- them yet. The highest sequence is the scan cursor; a NULL row marks a
-- cursor that ends on a non-membership entry.
CREATE TABLE hub_membership_scan (
    sequence INTEGER PRIMARY KEY CHECK(sequence > 0),
    candidate BLOB NULL
);
CREATE INDEX registry_journal_cutover
    ON registry_journal(op) WHERE op='agent.cutover';
CREATE INDEX agent_move_agent_history
    ON agent_move(agent_id, created_at_ms, cut_id);
CREATE INDEX hub_attempt_open ON hub_attempt(request_key, step) WHERE outcome IS NULL;
"#;

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct HubContinuation {
    pub entry_id: String,
    pub now: i64,
    pub reply: Value,
    pub roots: Option<HubRoots>,
    pub consent: Option<HubConsent>,
    bindings: Vec<crate::binding::PreparedBinding>,
    mappings: Vec<crate::shared_entry::RootKeyMapping>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    folder_approvals: Option<HubFolderApprovals>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    catalog_generation: Option<Box<crate::catalog_agent::CatalogGenerationWrite>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    install_approval: Option<Box<crate::catalog_install_target::InstallApprovalWrite>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub install_replan: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_fence: Option<crate::catalog_review_v2::ReviewFence>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mail_receipt: Option<crate::mail_assignments::MailCommitReceipt>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mail_history: Vec<crate::mail_assignments::history::Report>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub report_mail_retirement: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub catalog_install_pins: Vec<crate::catalog_agent::CatalogPin>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) catalog_use_agents: Vec<String>,
    /// The name Callosum reported for this computer when a `member.set_name`
    /// was prepared. Saved locally when that entry applies, never sent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    callosum_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    transfer: Option<RootTransfer>,
}

/// This computer's half of `move_root_to_new_project`: its registered folder
/// leaves the old project when the entry that creates the new one applies.
/// Other computers keep their checkouts where they are, so it is never sent.
#[derive(Clone, Debug, Deserialize, Serialize)]
struct RootTransfer {
    from_project: String,
    root: String,
}

impl RootTransfer {
    /// Take the folder out of its old project, with its binding, approval and
    /// worker containers, as the local operation does. A folder that has since
    /// left that project stays as it is, and `local_image` refuses it if it now
    /// belongs to a third one.
    fn detach(&self, tx: &Transaction<'_>, now: i64) -> rusqlite::Result<()> {
        let owned: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM project_root WHERE canonical_root=?1 AND project_id=?2)",
            [&self.root, &self.from_project],
            |r| r.get(0),
        )?;
        if !owned {
            return Ok(());
        }
        let removal = serde_json::to_value(crate::RemoveRootRequest {
            project_id: self.from_project.clone(),
            root: self.root.clone(),
            actor: None,
        })
        .map_err(crate::shared_entry::decode_error)?;
        let op = "remove_root";
        let seq = super::append(tx, op, &removal, "log", None, now, "entorhinal")?;
        crate::binding::replay_root_op(tx, seq, op, &removal, now)?;
        Ok(())
    }
}

impl HubContinuation {
    pub fn install_approval(&self) -> Option<&crate::catalog_install_target::InstallApprovalWrite> {
        self.install_approval.as_deref()
    }

    pub fn with_callosum_name(mut self, name: Option<String>) -> Self {
        self.callosum_name = name;
        self
    }

    /// Record that the previewed entry moves a registered folder out of
    /// `request.from_project_id`. The folder's recorded key moves with it:
    /// `prepare` finds none, because it only derives keys for new folders.
    pub fn with_root_transfer(
        mut self,
        request: &crate::MoveRootToNewProjectRequest,
    ) -> Result<Self, RegistryError> {
        let root = self
            .roots
            .as_ref()
            .and_then(|roots| roots.roots.first())
            .ok_or_else(|| domain("record_invalid", "a folder move names no folder"))?
            .clone();
        let key: Option<crate::RootKey> =
            serde_json::from_value(self.reply["result"]["rootKey"].clone())
                .map_err(crate::shared_entry::decode_error)?;
        if let Some(key) = key {
            self.mappings = vec![crate::shared_entry::RootKeyMapping {
                canonical_root: root.clone(),
                kind: key.kind,
                root_key: key.root_key,
            }];
        }
        self.transfer = Some(RootTransfer {
            from_project: request.from_project_id.clone(),
            root,
        });
        Ok(self)
    }

    pub fn with_catalog_use_agents(mut self, agents: Vec<String>) -> Self {
        self.catalog_use_agents = agents;
        self
    }

    pub fn with_install_approval(
        mut self,
        approval: Option<Box<crate::catalog_install_target::InstallApprovalWrite>>,
    ) -> Self {
        self.install_approval = approval;
        self
    }
    pub fn with_catalog_generation(
        mut self,
        generation: Option<Box<crate::catalog_agent::CatalogGenerationWrite>>,
    ) -> Self {
        self.catalog_generation = generation;
        self
    }

    pub fn prepare(
        store: &RegistryStore,
        entry_id: &str,
        now: i64,
        reply: Value,
        roots: Option<HubRoots>,
        label: Option<&str>,
        consent: Option<HubConsent>,
    ) -> Result<Self, RegistryError> {
        Self::prepare_with_approvals(store, entry_id, now, reply, roots, label, consent, None)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn prepare_with_approvals(
        store: &RegistryStore,
        entry_id: &str,
        now: i64,
        reply: Value,
        roots: Option<HubRoots>,
        label: Option<&str>,
        consent: Option<HubConsent>,
        folder_approvals: Option<HubFolderApprovals>,
    ) -> Result<Self, RegistryError> {
        let mut bindings = Vec::new();
        let mut mappings = Vec::new();
        if let Some(roots) = &roots {
            for root in &roots.roots {
                let key = store.read(|conn| {
                    Ok(crate::root_keys::incoming(
                        conn,
                        &roots.project,
                        root,
                        label,
                    ))
                })??;
                if let Some(key) = key {
                    mappings.push(crate::shared_entry::RootKeyMapping {
                        canonical_root: root.clone(),
                        kind: key.kind,
                        root_key: key.root_key,
                    });
                }
                if folder_approvals.is_none() {
                    match store.prepare_hub_binding(root) {
                        Ok(binding) => bindings.push(binding),
                        Err(RegistryError::Domain { code, .. })
                            if code == "root_identity_unverifiable" => {}
                        Err(error) => return Err(error),
                    }
                }
            }
        }
        Ok(Self {
            entry_id: entry_id.into(),
            now,
            reply,
            roots,
            consent,
            bindings,
            mappings,
            folder_approvals,
            catalog_generation: None,
            install_approval: None,
            install_replan: None,
            review_fence: None,
            mail_receipt: None,
            mail_history: Vec::new(),
            report_mail_retirement: false,
            catalog_install_pins: Vec::new(),
            catalog_use_agents: Vec::new(),
            callosum_name: None,
            transfer: None,
        })
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct HubRoots {
    pub project: String,
    pub roots: Vec<String>,
    pub parents: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct HubConsent {
    request: crate::agent::consent::ConsentRequest,
    authorization: crate::agent::consent::Authorization,
    action: String,
    target: Value,
    granted: Option<crate::agent::consent::StandingGrant>,
    now_ms: i64,
}

impl From<crate::agent::consent::ConsentCommit> for HubConsent {
    fn from(commit: crate::agent::consent::ConsentCommit) -> Self {
        Self {
            request: commit.request,
            authorization: commit.authorization,
            action: commit.action,
            target: commit.target,
            granted: commit.granted,
            now_ms: commit.now_ms,
        }
    }
}

#[derive(Deserialize, Serialize)]
struct LocalImage {
    roots: Option<HubRoots>,
    mappings: Vec<crate::shared_entry::RootKeyMapping>,
    now: i64,
}

fn restore_roots(tx: &Transaction<'_>, image: &LocalImage) -> rusqlite::Result<()> {
    if let Some(intent) = &image.roots {
        for root in &intent.roots {
            tx.execute("INSERT OR IGNORE INTO project_root(canonical_root,project_id,added_at) VALUES(?1,?2,?3)", params![root, intent.project, image.now])?;
            tx.execute("INSERT OR IGNORE INTO project_alias(old_id,project_id,created_at) VALUES(?1,?2,?3)", params![crate::implicit_project_id(root), intent.project, image.now])?;
        }
        for parent in &intent.parents {
            tx.execute("INSERT OR IGNORE INTO derived_root_parent(canonical_parent,project_id) VALUES(?1,?2)", params![parent, intent.project])?;
        }
    }
    crate::shared_entry::replay_root_keys(tx, json!({"mappings":image.mappings}))
}

pub(crate) fn replay_hub_local(tx: &Transaction<'_>, value: Value) -> rusqlite::Result<()> {
    let image: Option<LocalImage> =
        serde_json::from_value(value).map_err(crate::shared_entry::decode_error)?;
    if let Some(image) = image {
        restore_roots(tx, &image)?;
    }
    Ok(())
}

fn local_image(
    tx: &Transaction<'_>,
    continuation: &HubContinuation,
) -> Result<LocalImage, RegistryError> {
    let mut mappings = Vec::new();
    if let Some(roots) = &continuation.roots {
        for (table, column, paths) in [
            ("project_root", "canonical_root", &roots.roots),
            ("derived_root_parent", "canonical_parent", &roots.parents),
        ] {
            for path in paths {
                let owner: Option<String> = tx
                    .query_row(
                        &format!("SELECT project_id FROM {table} WHERE {column}=?1"),
                        [path],
                        |r| r.get(0),
                    )
                    .optional()?;
                if let Some(owner) = owner.filter(|owner| owner != &roots.project) {
                    return Err(root_conflict(
                        &owner,
                        format!("{path} now belongs to another project"),
                    ));
                }
            }
        }
        for key in &continuation.mappings {
            let present: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM project_root_key WHERE project_id=?1 AND kind=?2 AND root_key=?3)",
                params![roots.project, key.kind, key.root_key], |r| r.get(0))?;
            if present {
                mappings.push(key.clone());
            }
        }
    }
    Ok(LocalImage {
        roots: continuation.roots.clone(),
        mappings,
        now: continuation.now,
    })
}

fn local_for_entry(
    conn: &Connection,
    entry: &crate::remote_apply::RemoteEntry,
) -> rusqlite::Result<Option<(String, HubContinuation, i64)>> {
    conn.query_row(
        "SELECT a.request_key,a.continuation,a.expected FROM hub_attempt a
          JOIN hub_attempt_send s ON s.request_key=a.request_key WHERE s.op_id=?1 AND a.key='ck.fleet.idlog'
          AND a.continuation IS NOT NULL AND a.outcome IS NULL AND a.expected+1=?2-(SELECT hub_log_base FROM identity_log_state WHERE id=1)",
        params![entry.entry_id, entry.position], |r| Ok((r.get(0)?,
            serde_json::from_str(&r.get::<_, String>(1)?).map_err(crate::shared_entry::decode_error)?, r.get(2)?)),
    ).optional()
}

impl RegistryStore {
    pub(crate) fn check_hub_bindings(
        &self,
        entry: &crate::remote_apply::RemoteEntry,
    ) -> Result<Vec<String>, RegistryError> {
        let local = self.read(|conn| local_for_entry(conn, entry))?;
        Ok(local
            .into_iter()
            .flat_map(|(_, continuation, _)| continuation.bindings)
            .filter(|binding| binding.still_present())
            .map(|binding| binding.root)
            .collect())
    }
}

pub(crate) fn report_retirement_mail_removal(
    tx: &Transaction<'_>,
    entry: &crate::remote_apply::RemoteEntry,
    agent_id: &str,
) -> rusqlite::Result<()> {
    if let Some((_, continuation, _)) = local_for_entry(tx, entry)? {
        if continuation.report_mail_retirement {
            crate::mail_assignments::history::retire(tx, agent_id, continuation.now)?;
        }
    }
    Ok(())
}

pub(crate) fn apply_hub_local(
    tx: &Transaction<'_>,
    entry: &crate::remote_apply::RemoteEntry,
    present: &[String],
) -> rusqlite::Result<()> {
    let Some((request_key, continuation, expected)) = local_for_entry(tx, entry)? else {
        return Ok(());
    };
    tx.execute_batch("SAVEPOINT hub_local_write")?;
    let result = (|| {
        if let Some(transfer) = &continuation.transfer {
            transfer.detach(tx, continuation.now)?;
        }
        let image = local_image(tx, &continuation)?;
        restore_roots(tx, &image)?;
        let value = serde_json::to_value(image).map_err(crate::shared_entry::decode_error)?;
        let mut seq = super::append(
            tx,
            HUB_LOCAL,
            &value,
            "log",
            None,
            continuation.now,
            "entorhinal",
        )?;
        let mut reply = continuation.reply.clone();
        let mut unbound = Vec::new();
        if let Some(roots) = &continuation.roots {
            // The preview rolled back its local writes. Supersede the local
            // identity now that the managed roots actually land here.
            crate::unmanaged::supersede(tx, &roots.project, &roots.roots)?;
            if let Some(approvals) = &continuation.folder_approvals {
                approvals.apply(tx, &roots.project, continuation.now, &mut seq)?;
            }
            for binding in &continuation.bindings {
                if present.contains(&binding.root) {
                    match binding.write(tx, &roots.project, "log", "entorhinal") {
                        Ok(Some((bound_seq, _))) => seq = bound_seq,
                        Ok(None) => {}
                        // The shared registration can land without a local binding.
                        // In particular, it cannot turn an old Git binding into
                        // a plain folder binding implicitly.
                        Err(RegistryError::Domain { code, .. })
                            if code == "root_identity_unverifiable" =>
                        {
                            unbound.push(&binding.root);
                        }
                        Err(error) => return Err(error),
                    }
                } else {
                    unbound.push(&binding.root);
                }
            }
        }
        if let Some(result) = reply.get_mut("result").and_then(Value::as_object_mut) {
            if let Some(generation) = result.get_mut("generation") {
                *generation = seq.into();
            }
            if !unbound.is_empty() {
                result.insert("unboundRoots".into(), json!(unbound));
            }
        }
        if continuation.catalog_generation.is_some() {
            // An old process can have sent its pin entry before the upgrade.
            // The log position still lands, but must not recreate local pins or grants.
            return Err(RegistryError::Domain {
                code: "operation_retired".into(),
                message: "per-Fonso catalog installs are retired".into(),
                detail: Some(json!({"replacement":"catalog.install_target_set"})),
            });
        }
        if let Some(approval) = &continuation.install_approval {
            let digest = reply["result"]["pin_digest"].as_str().ok_or_else(|| {
                crate::mutations::domain("record_invalid", "install receipt has no pin digest")
            })?;
            approval.apply(tx, digest, &reply, continuation.now)?;
        }
        if let Some(review) = &continuation.review_fence {
            // This continuation was authorized before the authoritative send.
            // Neither expiry nor a late acknowledgement revokes that decision.
            review.finish(tx, &reply["result"], crate::now_unix_millis())?;
        }
        if let Some(receipt) = &continuation.mail_receipt {
            crate::mail_assignments::complete_landed_review(tx, receipt)?;
            crate::mail_assignments::history::enqueue(tx, &continuation.mail_history)?;
        }
        if let Some(name) = &continuation.callosum_name {
            crate::remote_apply::record_callosum_name(tx, name)?;
        }
        if let Some(consent) = continuation.consent.clone() {
            let consent = crate::agent::consent::ConsentCommit {
                request: consent.request,
                authorization: consent.authorization,
                action: consent.action,
                target: consent.target,
                granted: consent.granted,
                now_ms: consent.now_ms,
            };
            crate::agent::consent::complete(tx, &consent, &reply["result"])?;
        }
        Ok::<_, RegistryError>(reply)
    })();
    let reply = match result {
        Ok(reply) => reply,
        Err(RegistryError::Domain {
            code,
            message,
            detail,
        }) => {
            tx.execute_batch("ROLLBACK TO hub_local_write")?;
            let error = json!({"code":code,"message":message,"detail":detail});
            if let Some(review) = &continuation.review_fence {
                review.refuse(tx, &error, crate::now_unix_millis())?;
            }
            json!({"error":error})
        }
        Err(error) => return Err(rusqlite::Error::ToSqlConversionFailure(Box::new(error))),
    };
    tx.execute_batch("RELEASE hub_local_write")?;
    let outcome = json!({"status":"landed","position":expected + 1});
    tx.execute("UPDATE hub_attempt SET outcome=?1,outcome_op_id=?2,outcome_at_ms=?3 WHERE request_key=?4 AND outcome IS NULL",
        params![outcome.to_string(), entry.entry_id, crate::now_unix_millis(), request_key])?;
    tx.execute("INSERT INTO hub_local_reply(request_key,params_digest,reply) SELECT request_key,params_digest,?1 FROM hub_attempt WHERE request_key=?2",
        params![reply.to_string(), request_key])?;
    Ok(())
}
use std::cell::RefCell;

struct Attempt {
    id: String,
    preview: Option<Preview>,
    folder_approvals: Option<HubFolderApprovals>,
    catalog_generation: Option<Box<crate::catalog_agent::CatalogGenerationWrite>>,
}
type Preview = Box<
    dyn FnOnce(
        Vec<u8>,
        Value,
        Option<HubFolderApprovals>,
        Option<Box<crate::catalog_agent::CatalogGenerationWrite>>,
    ),
>;
thread_local! {
    static ATTEMPT: RefCell<Option<Attempt>> = const { RefCell::new(None) };
}

pub(crate) fn entry_id() -> Option<String> {
    ATTEMPT.with(|slot| slot.borrow().as_ref().map(|attempt| attempt.id.clone()))
}

pub(crate) fn stage_folder_approvals(approvals: HubFolderApprovals) {
    ATTEMPT.with(|slot| {
        if let Some(attempt) = slot.borrow_mut().as_mut() {
            attempt.folder_approvals = Some(approvals);
        }
    });
}

pub(crate) fn stage_catalog_generation(generation: crate::catalog_agent::CatalogGenerationWrite) {
    ATTEMPT.with(|slot| {
        if let Some(attempt) = slot.borrow_mut().as_mut() {
            attempt.catalog_generation = Some(Box::new(generation));
        }
    });
}

impl RegistryStore {
    /// Look up a reply by request key and operation name, and refuse a key that
    /// was already used for a different operation. Otherwise a request could
    /// receive another operation's reply. Use the read connection so this check
    /// does not wait for a database write or contact the log.
    pub fn shared_request_cache(
        &self,
        op: &str,
        key: Option<&str>,
    ) -> Result<Option<Vec<u8>>, RegistryError> {
        let result = self.read(|conn| {
            if let Some(blob) = cached(conn, op, key)? {
                return Ok(Ok(Some(blob)));
            }
            if let Some(key) = key {
                let other: Option<String> = conn
                    .query_row(
                        "SELECT op FROM registry_journal WHERE request_key=?1",
                        [key],
                        |r| r.get(0),
                    )
                    .optional()?;
                if let Some(other) = other.filter(|other| other != op) {
                    return Ok(Err(domain(
                        "request_key_reused_across_ops",
                        format!("request_key is already bound to op '{other}'"),
                    )));
                }
            }
            Ok(Ok(None))
        })?;
        result
    }

    pub fn preview_hub_write<E: From<RegistryError>>(
        &self,
        id: String,
        preview: impl FnOnce(Vec<u8>, Value) + 'static,
        operation: impl FnOnce() -> Result<Vec<u8>, E>,
    ) -> Result<Vec<u8>, E> {
        self.preview_hub_write_with_approvals(
            id,
            move |entry, reply, _| preview(entry, reply),
            operation,
        )
    }

    pub fn preview_hub_write_with_approvals<E: From<RegistryError>>(
        &self,
        id: String,
        preview: impl FnOnce(Vec<u8>, Value, Option<HubFolderApprovals>) + 'static,
        operation: impl FnOnce() -> Result<Vec<u8>, E>,
    ) -> Result<Vec<u8>, E> {
        self.preview_hub_write_with_local(
            id,
            move |entry, reply, approvals, _| preview(entry, reply, approvals),
            operation,
        )
    }

    pub fn preview_hub_write_with_local<E: From<RegistryError>>(
        &self,
        id: String,
        preview: impl FnOnce(
                Vec<u8>,
                Value,
                Option<HubFolderApprovals>,
                Option<Box<crate::catalog_agent::CatalogGenerationWrite>>,
            ) + 'static,
        operation: impl FnOnce() -> Result<Vec<u8>, E>,
    ) -> Result<Vec<u8>, E> {
        ATTEMPT.with(|slot| {
            assert!(slot.borrow().is_none(), "nested shared attempt");
            *slot.borrow_mut() = Some(Attempt {
                id,
                preview: Some(Box::new(preview)),
                folder_approvals: None,
                catalog_generation: None,
            });
        });
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                ATTEMPT.with(|slot| {
                    slot.borrow_mut().take();
                });
            }
        }
        let _reset = Reset;
        operation()
    }
    pub fn root_count(&self, project_id: &str) -> Result<i64, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM project_root WHERE project_id=?1",
                [project_id],
                |r| r.get(0),
            )
        })
    }

    /// Whether this machine satisfies the project-folder precondition for
    /// receiving a Fonso of `project_id` via move or archive restore.
    ///
    /// A rootless (`--no-folder`) project has no checkout on any computer, so
    /// it needs zero local roots; a folder-backed project still requires at
    /// least one registered local root here. An unregistered project returns
    /// `false`.
    pub fn project_checked_out_for_move(&self, project_id: &str) -> Result<bool, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT COALESCE(
                    (SELECT rootless = 1
                        OR EXISTS(SELECT 1 FROM project_root WHERE project_id=?1)
                     FROM project WHERE project_id=?1),
                    0)",
                [project_id],
                |r| r.get(0),
            )
        })
    }
}

pub(crate) fn finish(tx: &Transaction<'_>, seq: Option<i64>) -> Result<(), RegistryError> {
    ATTEMPT.with(|slot| {
        let Some(seq) = seq else {
            return Ok(());
        };
        let mut slot = slot.borrow_mut();
        let Some(attempt) = slot.as_mut() else {
            return Ok(());
        };
        let entry: Option<Vec<u8>> = tx
            .query_row(
                "SELECT entry FROM registry_journal WHERE seq=?1 AND stream='shared'",
                [seq],
                |r| r.get(0),
            )
            .optional()?
            .flatten();
        let Some(entry) = entry else {
            return Ok(());
        };
        if entry.len() > 256 * 1024 {
            return Err(domain(
                "shared_entry_too_large",
                format!("shared entry is {} bytes; cap is 262144 bytes", entry.len()),
            ));
        }
        let reply: Option<String> = tx.query_row(
            "SELECT response_json FROM registry_journal WHERE seq=?1",
            [seq],
            |r| r.get(0),
        )?;
        let reply = reply
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(crate::shared_entry::decode_error)?
            .unwrap_or_else(|| json!({"result":{}}));
        let preview = attempt
            .preview
            .take()
            .expect("hub preview already captured a shared write");
        preview(
            entry,
            reply,
            attempt.folder_approvals.take(),
            attempt.catalog_generation.take(),
        );
        Err(domain("hub_write_preview", "shared preview rolled back"))
    })
}

#[cfg(test)]
mod tests {
    use std::{cell::RefCell, process::Command, rc::Rc};

    use super::*;
    use crate::{
        hub_store::{HubAttemptSend, HubAttemptWrite},
        mutations::tests::Fixture,
        remote_apply::RemoteEntry,
        AddRootRequest, MoveRootToNewProjectRequest, RegisterRequest, ResolveRootKeyRequest,
    };

    const PROJECT: &str = "pj-P";
    const KEY: &str = "test/separated";

    fn repo(f: &Fixture, name: &str, remote: &str) -> String {
        let root = f.dir(name);
        let url = format!("https://github.com/{remote}.git");
        for args in [
            &["init", "--quiet"][..],
            &["remote", "add", "origin", url.as_str()][..],
        ] {
            let status = Command::new("git").arg("-C").arg(&root).args(args).status();
            assert!(status.unwrap().success(), "git {args:?}");
        }
        root
    }

    /// A sharing computer whose project has two folders. Returns the one that
    /// moves, bound and approved.
    fn computer(label: &str) -> (Fixture, String) {
        let f = Fixture::new(label);
        f.store
            .apply_entry("identity_log.enable", "{}", "fixture", None, |tx| {
                tx.execute("UPDATE identity_log_state SET state='enabled'", [])?;
                tx.execute(
                    "INSERT INTO self_identity VALUES(1,?1,1)",
                    ["ab".repeat(16)],
                )?;
                Ok(())
            })
            .unwrap();
        f.store
            .register(RegisterRequest {
                project_id: Some(PROJECT.into()),
                name: "Project".into(),
                roots: vec![repo(&f, "kept", "test/kept")],
                ..Default::default()
            })
            .unwrap();
        let moved = repo(&f, "moved", KEY);
        f.store
            .add_root(AddRootRequest {
                project_id: PROJECT.into(),
                root: moved.clone(),
                ..Default::default()
            })
            .unwrap();
        f.store.bind_root(&moved, "test").unwrap();
        f.store.approve_root(&moved, "test").unwrap();
        f.store
            .db
            .with_conn_fenced(|tx| {
                tx.execute("UPDATE identity_log_state SET hub_log_base=0", [])?;
                Ok(())
            })
            .unwrap();
        (f, moved)
    }

    fn owner(f: &Fixture, root: &str) -> String {
        f.store.resolve(root).unwrap().project_id
    }

    fn approval(f: &Fixture, root: &str) -> (String, Option<String>) {
        let trust = f.store.trust(root).unwrap().root_fields.unwrap();
        let record = trust.root_records.iter().find(|r| r.root == root).unwrap();
        (
            record.approval.state.to_string(),
            record.registration_epoch.clone(),
        )
    }

    #[test]
    fn unmanaged_promotion_cleans_up_only_when_the_shared_registration_lands() {
        let (f, _) = computer("hub-unmanaged-promote");
        let root = f.dir("personal");
        let project = "pj-0011223344556677";
        f.store
            .db
            .with_conn_fenced(|tx| {
                tx.execute(
                    "INSERT INTO unmanaged_project VALUES(?1,?2,1,1)",
                    [project, &root],
                )
            })
            .unwrap();
        let captured = Rc::new(RefCell::new(None));
        let output = captured.clone();
        let id = "cd".repeat(16);
        let preview = f.store.preview_hub_write(
            id.clone(),
            move |body, reply| *output.borrow_mut() = Some((body, reply)),
            || {
                f.store.register(RegisterRequest {
                    name: "Promoted".into(),
                    roots: vec![root.clone()],
                    ..Default::default()
                })
            },
        );
        assert!(preview
            .unwrap_err()
            .to_string()
            .starts_with("hub_write_preview"));
        assert!(f.store.unmanaged_root(project).unwrap().unmanaged);
        let (entry, reply) = captured.take().unwrap();
        assert_eq!(reply["result"]["projectId"], project);
        let shared = std::str::from_utf8(&entry).unwrap();
        assert!(!shared.contains(&root) && !shared.contains("unmanaged_project"));
        let continuation = HubContinuation::prepare(
            &f.store,
            &id,
            70,
            reply,
            Some(HubRoots {
                project: project.into(),
                roots: vec![root.clone()],
                parents: Vec::new(),
            }),
            None,
            None,
        )
        .unwrap();
        let write = HubAttemptWrite {
            request_key: "promote".into(),
            params_digest: "digest".into(),
            key: "ck.fleet.idlog".into(),
            expected: 0,
            value: entry.clone(),
            step: "fixture".into(),
        };
        let send = HubAttemptSend {
            op_id: id.clone(),
            sent_at_ms: 70,
            process: "fixture".into(),
        };
        assert!(f
            .store
            .persist_hub_attempt_with_local(&write, &send, None, Some(&continuation))
            .unwrap());
        f.store
            .apply_hub_remote_entry(
                &RemoteEntry {
                    position: 1,
                    entry_id: id,
                    author: "ab".repeat(16),
                    signer: "fixture".into(),
                    key_id: "fixture".into(),
                    envelope_version: 1,
                    kind: "change".into(),
                    entry,
                },
                0,
                b"fixture",
            )
            .unwrap();
        assert!(!f.store.unmanaged_root(project).unwrap().unmanaged);
        assert_eq!(owner(&f, &root), project);
        assert!(f.store.verify().unwrap().ok);
        assert!(f.store.rebuild().unwrap().replay.ok);
        assert_eq!(owner(&f, &root), project);
    }

    #[test]
    fn hub_move_root_transfers_the_folder_only_on_the_computer_that_asked() {
        let (local, moved) = computer("hub-move-root-local");
        let (peer, theirs) = computer("hub-move-root-peer");
        let before = approval(&local, &moved);
        assert_eq!(before.0, "approved");
        let request = MoveRootToNewProjectRequest {
            from_project_id: PROJECT.into(),
            root: moved.clone(),
            name: "Separated".into(),
            actor: None,
        };

        let captured = Rc::new(RefCell::new(None));
        let output = captured.clone();
        let id = "cd".repeat(16);
        let previewed = local.store.preview_hub_write(
            id.clone(),
            move |body, reply| *output.borrow_mut() = Some((body, reply)),
            || {
                local
                    .store
                    .with_principal("direct")
                    .move_root_to_new_project_at(request.clone(), 70)
            },
        );
        assert!(previewed.is_err());
        assert_eq!(owner(&local, &moved), PROJECT, "the preview rolled back");
        let (bytes, reply) = captured.take().unwrap();
        let project = reply["result"]["projectId"].as_str().unwrap().to_owned();
        let continuation = HubContinuation::prepare(
            &local.store,
            &id,
            70,
            reply,
            Some(HubRoots {
                project: project.clone(),
                roots: vec![moved.clone()],
                parents: Vec::new(),
            }),
            None,
            None,
        )
        .unwrap()
        .with_root_transfer(&request)
        .unwrap();

        let shared = String::from_utf8(bytes.clone()).unwrap();
        assert!(!shared.contains(&moved) && !shared.contains("from_project"));
        let write = HubAttemptWrite {
            request_key: "move".into(),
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
            author: "ab".repeat(16),
            signer: "fixture".into(),
            key_id: "fixture".into(),
            envelope_version: 1,
            kind: "change".into(),
            entry: bytes,
        };
        for f in [&local, &peer] {
            f.store
                .apply_hub_remote_entry(&entry, 0, b"fixture")
                .unwrap();
        }

        let reply = local.store.hub_local_reply("move", "digest").unwrap();
        let reply: Value = serde_json::from_slice(&reply.unwrap()).unwrap();
        assert!(reply.get("error").is_none(), "{reply}");
        assert_eq!(reply["result"]["projectId"], project.as_str());
        let check = || {
            assert_eq!(owner(&local, &moved), project);
            assert_eq!(local.store.root_count(PROJECT).unwrap(), 1);
            let roots = local
                .store
                .resolve_root_key(ResolveRootKeyRequest {
                    project_id: project.clone(),
                    kind: "remote".into(),
                    root_key: KEY.into(),
                })
                .unwrap()
                .roots;
            assert_eq!(roots, [moved.as_str()], "the folder's key moved with it");
            // The new project's folder needs a fresh approval.
            let after = approval(&local, &moved);
            assert_eq!(after.0, "unapproved");
            assert!(after.1.is_some());
            assert_ne!(after.1, before.1);
        };
        check();
        assert!(local.store.verify().unwrap().ok);
        local.store.rebuild().unwrap();
        check();

        // Another computer's checkout stays in the project it was added to.
        assert_eq!(owner(&peer, &theirs), PROJECT);
        assert_eq!(peer.store.root_count(PROJECT).unwrap(), 2);
        assert!(peer.store.verify().unwrap().ok);
    }

    #[test]
    fn hub_continuation_saved_without_a_root_transfer_still_decodes() {
        let (local, moved) = computer("hub-move-root-saved");
        let request = MoveRootToNewProjectRequest {
            from_project_id: PROJECT.into(),
            root: moved.clone(),
            name: "Separated".into(),
            actor: None,
        };
        let continuation = HubContinuation::prepare(
            &local.store,
            "entry",
            70,
            json!({"result":{"rootKey":{"kind":"remote","rootKey":KEY}}}),
            Some(HubRoots {
                project: "pj-new".into(),
                roots: vec![moved],
                parents: Vec::new(),
            }),
            None,
            None,
        )
        .unwrap();
        let old = serde_json::to_value(&continuation).unwrap();
        assert!(old.get("transfer").is_none());
        let decoded: HubContinuation = serde_json::from_value(old).unwrap();
        let transfer = decoded.with_root_transfer(&request).unwrap();
        let saved = serde_json::to_value(&transfer).unwrap();
        assert_eq!(saved["transfer"]["from_project"], PROJECT);
        assert_eq!(saved["mappings"][0]["root_key"], KEY);
    }

    #[test]
    fn project_checked_out_for_move_allows_rootless_and_requires_local_root_for_folder_backed() {
        let (local, _) = computer("project-checked-out-for-move");
        // Seeded folder-backed project with local roots passes.
        assert!(local.store.project_checked_out_for_move(PROJECT).unwrap());
        // Unknown project refuses.
        assert!(!local
            .store
            .project_checked_out_for_move("pj-missing")
            .unwrap());
        // Rootless project with zero local roots passes; folder-backed project
        // with zero local roots refuses.
        local
            .store
            .apply_entry("fixture.projects", "{}", "fixture", None, |tx| {
                tx.execute(
                    "INSERT INTO project(project_id,name,rootless) VALUES('pj-rootless','No Folder',1)",
                    [],
                )?;
                tx.execute(
                    "INSERT INTO project(project_id,name,rootless) VALUES('pj-empty','No Checkout',0)",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        assert!(local
            .store
            .project_checked_out_for_move("pj-rootless")
            .unwrap());
        assert!(!local
            .store
            .project_checked_out_for_move("pj-empty")
            .unwrap());
    }
}
