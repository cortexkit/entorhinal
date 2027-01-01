//! Applies entries received from the identity log, which engram has already
//! verified, to this machine's store. An entry that can't be decoded, names an
//! unknown operation or leaves the store inconsistent is refused and rolled
//! back, never skipped. Received entries decode strictly, except that project
//! after-images from before migration 13 omit the nullable domain column. That
//! omission means unset on both inbound apply and journal replay.

use rusqlite::{params, Transaction};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::{
    agent::AgentChangeEntry,
    mutations::{append, domain},
    shared_entry::{canonical_bytes, decode_error, ProjectEntry},
    RegistryError, RegistryStore,
};

pub const ENVELOPE_VERSION: i64 = 1;
const AGENT_OPS: &[&str] = &[
    "agent.create",
    "agent.rename",
    "agent.update_tag",
    "agent.set_labels",
    "agent.set_avatar",
    "agent.set_github_identity",
    crate::agent::SET_SUPERVISOR_OP,
    "agent.dispose",
    "agent.merge",
    "agent.set_namespace",
];

/// The log coordinator supplies decoded bytes, not hex, after checking paging
/// and signatures. This layer independently checks the supported envelope.
pub struct RemoteEntry {
    pub position: i64,
    pub entry_id: String,
    pub author: String,
    pub signer: String,
    pub key_id: String,
    pub envelope_version: i64,
    pub kind: String,
    pub entry: Vec<u8>,
}

enum Decoded {
    FolderPresence(crate::folder_presence::PresenceEntry),
    Project(ProjectEntry),
    Agent(Box<AgentChangeEntry>),
    Member(crate::shared_entry::MemberName),
    MemberBox(crate::member_box::MemberBox),
    RetiredPins(Value),
    CatalogCutover(crate::catalog_cutover::Entry),
    InstallPins(crate::catalog_install_target::InstallPinSet),
    CatalogRemove(crate::catalog_remove::Entry),
    CatalogUse(crate::catalog_use::Entry),
    ProjectPack(crate::project_pack::PackEntry),
    ProjectDefaults(crate::project_pack::defaults::Entry),
    User(crate::user_profile::UserEntry),
    AutoUpdates(crate::catalog_auto_updates::SwitchEntry),
    AutoUpdateTried(crate::catalog_auto_updates::TriedEntry),
    Mail(Box<crate::mail_assignments::MailMutation>),
    Membership(Value),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SnapshotPart {
    snapshot_id: String,
    part: u64,
    parts: u64,
    op: String,
    tables: std::collections::BTreeMap<String, crate::shared_entry::TableChanges>,
    #[serde(default)]
    agents: Vec<AgentChangeEntry>,
    #[serde(default)]
    supersedes_through: Option<u64>,
    #[serde(default)]
    member_name: Option<crate::shared_entry::MemberName>,
    #[serde(default)]
    member_box: Option<crate::member_box::MemberBox>,
}

fn snapshot_part(entry: &RemoteEntry) -> Result<SnapshotPart, RegistryError> {
    let value: Value =
        serde_json::from_slice(&entry.entry).map_err(|e| domain("apply_failed", e.to_string()))?;
    let part: SnapshotPart =
        serde_json::from_slice(&entry.entry).map_err(|e| domain("apply_failed", e.to_string()))?;
    if entry.kind != "snapshot"
        || entry.envelope_version != ENVELOPE_VERSION
        || part.op != "shared.snapshot"
        || part.snapshot_id.is_empty()
        || part.part == 0
        || part.parts == 0
        || part.part > part.parts
        || (part.part != 1
            && (value.get("member_name").is_some() || value.get("member_box").is_some()))
        || part
            .member_box
            .as_ref()
            .is_some_and(|row| row.author != entry.author)
        || part
            .member_name
            .as_ref()
            .is_some_and(|name| name.author != entry.author)
    {
        return Err(domain("apply_failed", "invalid snapshot part"));
    }
    Ok(part)
}

/// Inspect a part without installing it. The coordinator uses this to buffer
/// incomplete snapshots; installation independently validates the whole group.
pub fn snapshot_part_info(entry: &RemoteEntry) -> Result<(String, u64, u64), RegistryError> {
    let part = snapshot_part(entry)?;
    Ok((part.snapshot_id, part.part, part.parts))
}

/// Returns `supersedes_through` for a complete snapshot: the last log position
/// the snapshot replaces, or None for an ordinary snapshot. Every part must
/// carry the same value (or none), and it must equal the position just before
/// the snapshot's first part. Whether entries up to that position all share
/// the snapshot's author is checked separately, by catch-up, which re-reads
/// the log; this function sees only the snapshot parts.
pub fn snapshot_supersedes_through(entries: &[RemoteEntry]) -> Result<Option<u64>, RegistryError> {
    let parts = entries
        .iter()
        .map(snapshot_part)
        .collect::<Result<Vec<_>, _>>()?;
    let Some(first) = parts.first() else {
        return Ok(None);
    };
    for (entry, part) in entries.iter().zip(&parts) {
        if part.supersedes_through != first.supersedes_through {
            return Err(domain(
                "apply_failed",
                format!(
                    "supersede invariant: parts disagree on supersedes_through at position {}",
                    entry.position
                ),
            ));
        }
    }
    if let Some(through) = first.supersedes_through {
        if entries[0].position < 1 || through != (entries[0].position - 1) as u64 {
            return Err(domain(
                "apply_failed",
                format!(
                    "supersede invariant: boundary is not the preceding position at position {}",
                    entries[0].position
                ),
            ));
        }
    }
    Ok(first.supersedes_through)
}

/// Every stored agent as the after-image the wire carries, in agent_id order
/// with claims in claim_id order. It reads through the same loaders as the
/// agent reads, so the comparison with a received snapshot can't drift from
/// how agents are stored.
pub(crate) fn stored_agent_entries(
    conn: &rusqlite::Connection,
) -> rusqlite::Result<Vec<AgentChangeEntry>> {
    let ids = conn
        .prepare("SELECT agent_id FROM agent ORDER BY agent_id")?
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    ids.into_iter()
        .map(|id| {
            let row = crate::agent::load_row(conn, &id)?.ok_or_else(|| {
                decode_error(serde_json::Error::io(std::io::Error::other(format!(
                    "stored agent {id} has an invalid id"
                ))))
            })?;
            let claims = crate::agent::load_claims(conn, &id)?;
            Ok(AgentChangeEntry::new("agent.import", row, claims))
        })
        .collect()
}

/// Checks that a superseding snapshot only moves agent history forward from
/// `history`, the agents it replaces. Every agent must still be present, none
/// may go back to a lower generation or name version, an agent at the same
/// generation must be unchanged, and every existing name claim must be kept
/// (it may only gain a release time). A name or a live head may not move to a
/// different agent while the old holder stays live: one agent at a time can't
/// apply such a move under the database's unique indexes.
///
/// Readers run it before applying a superseding snapshot. The machine that
/// writes one must run it too, and refuse, so it never publishes a snapshot
/// every reader would reject.
pub fn validate_agent_extension(
    history: &[AgentChangeEntry],
    incoming: &[AgentChangeEntry],
) -> Result<(), RegistryError> {
    use std::collections::BTreeMap;
    let mut agents = BTreeMap::new();
    let mut claims = BTreeMap::new();
    let fork = |id: &str| {
        domain(
            "supersede_forks_agents",
            format!(
                "Fonso {id} has forked history; make name or live-head moves after superseding"
            ),
        )
    };
    for agent in incoming {
        if agent.agent_id != agent.row.agent_id
            || agent.agent_generation != agent.row.agent_generation
            || agents.insert(agent.agent_id.as_str(), agent).is_some()
        {
            return Err(fork(&agent.agent_id));
        }
        for claim in &agent.claims {
            if claim.agent_id != agent.agent_id || claims.insert(claim.claim_id, claim).is_some() {
                return Err(fork(&agent.agent_id));
            }
        }
    }
    for old in history {
        let new = agents.get(old.agent_id.as_str()).ok_or_else(|| {
            domain(
                "supersede_drops_agents",
                format!("Fonso {} is missing", old.agent_id),
            )
        })?;
        if new.row.agent_generation < old.row.agent_generation
            || new.row.name_version < old.row.name_version
        {
            return Err(domain(
                "supersede_regresses_agents",
                format!("Fonso {} regresses", old.agent_id),
            ));
        }
        if new.row.agent_generation == old.row.agent_generation && new.row != old.row {
            return Err(fork(&old.agent_id));
        }
        for claim in &old.claims {
            let Some(next) = claims.get(&claim.claim_id) else {
                return Err(fork(&old.agent_id));
            };
            let mut extended = claim.clone();
            if extended.released_at_ms.is_none() {
                extended.released_at_ms = next.released_at_ms;
            }
            if &extended != *next {
                return Err(fork(&old.agent_id));
            }
            if claim.released_at_ms.is_none()
                && incoming.iter().flat_map(|a| &a.claims).any(|next| {
                    next.released_at_ms.is_none()
                        && next.agent_id != claim.agent_id
                        && next.namespace_kind == claim.namespace_kind
                        && next.namespace_key == claim.namespace_key
                        && next.name_normalization_version == claim.name_normalization_version
                        && next.normalized_name == claim.normalized_name
                })
            {
                return Err(fork(&old.agent_id));
            }
        }
        if old.row.status == "live"
            && old.row.role == "head"
            && new.row.status == "live"
            && incoming.iter().any(|next| {
                next.agent_id != old.agent_id
                    && next.row.status == "live"
                    && next.row.role == "head"
                    && next.row.project_id == old.row.project_id
            })
        {
            return Err(fork(&old.agent_id));
        }
    }
    Ok(())
}

/// Migration 72. The computer name Callosum last reported when this machine
/// took it as its member name, or when the operator chose a name instead.
/// Callosum's name is only published when it differs from this row, so an
/// operator's choice holds until the name in Callosum changes.
///
/// Machine-local: it describes this computer's Callosum, so it is not
/// journaled or shared, and adopting a store from another machine clears it.
pub(crate) const V72_MEMBER_NAME_SYNC: &str = "\
CREATE TABLE member_name_sync (
    id INTEGER PRIMARY KEY CHECK(id=1),
    last_seen_callosum_name TEXT NOT NULL
);
";

/// What the member-name sync compares with the name Callosum reports.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MemberNameSync {
    /// This machine's own author, or None before it is learned.
    pub author: Option<String>,
    pub display_name: Option<String>,
    pub last_seen_callosum_name: Option<String>,
}

impl MemberNameSync {
    fn read(conn: &rusqlite::Connection) -> rusqlite::Result<Self> {
        conn.query_row(
            "SELECT (SELECT self_author FROM self_identity WHERE id=1),
                (SELECT display_name FROM member_name
                  WHERE author=(SELECT self_author FROM self_identity WHERE id=1)),
                (SELECT last_seen_callosum_name FROM member_name_sync WHERE id=1)",
            [],
            |row| {
                Ok(Self {
                    author: row.get(0)?,
                    display_name: row.get(1)?,
                    last_seen_callosum_name: row.get(2)?,
                })
            },
        )
    }
}

pub(crate) fn record_callosum_name(tx: &Transaction<'_>, name: &str) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO member_name_sync(id,last_seen_callosum_name) VALUES(1,?1)
         ON CONFLICT(id) DO UPDATE SET last_seen_callosum_name=excluded.last_seen_callosum_name",
        [name],
    )?;
    Ok(())
}

fn write_member_name(
    tx: &Transaction<'_>,
    name: &crate::shared_entry::MemberName,
    principal: &str,
) -> Result<(), RegistryError> {
    let body = canonical_bytes(&crate::shared_entry::MemberNameEntry {
        op: "member.set_name".into(),
        name: name.clone(),
    });
    let seq = append(
        tx,
        "member.set_name",
        &serde_json::from_slice::<Value>(&body).map_err(decode_error)?,
        "entorhinal",
        None,
        crate::now_unix_millis(),
        principal,
    )?;
    name.restore(tx)?;
    tx.execute(
        "UPDATE registry_journal SET stream='shared',entry=?1 WHERE seq=?2",
        params![body, seq],
    )?;
    crate::pending::finish(tx, Some(seq))
}

/// Every registry reply is wrapped in `result`, which the CLI requires; echo
/// the stored (trimmed) name so the operator sees what was saved.
fn member_name_reply(display_name: &str) -> Vec<u8> {
    serde_json::to_vec(&json!({"result": {"display_name": display_name}}))
        .expect("a JSON object with one string field always encodes")
}

impl RegistryStore {
    /// Name this machine. `callosum_name` is the name Callosum reported for it
    /// just before the write, saved in the same transaction. When the write is
    /// only previewed for the hub, nothing is saved here: the caller puts the
    /// name in the `HubContinuation`, which saves it when the entry applies.
    pub fn set_member_name_seen(
        &self,
        name: crate::shared_entry::MemberName,
        callosum_name: Option<&str>,
        principal: &str,
    ) -> Result<Vec<u8>, RegistryError> {
        self.member_name_tx(|tx| {
            write_member_name(tx, &name, principal)?;
            if let Some(seen) = callosum_name {
                record_callosum_name(tx, seen)?;
            }
            Ok(())
        })?;
        Ok(member_name_reply(&name.display_name))
    }

    pub fn set_member_name(
        &self,
        name: crate::shared_entry::MemberName,
        principal: &str,
    ) -> Result<Vec<u8>, RegistryError> {
        self.set_member_name_seen(name, None, principal)
    }

    pub fn member_name_sync(&self) -> Result<MemberNameSync, RegistryError> {
        self.read(MemberNameSync::read)
    }

    /// Take the name Callosum reports as this machine's member name, unless
    /// that name was already seen. A machine that already has the name only
    /// saves it as seen, without a journal row or shared entry. Everything is
    /// decided inside the transaction, so an operator's rename that commits
    /// first is never overwritten by a name it had already taken into account.
    pub fn sync_member_name(
        &self,
        callosum_name: &str,
        principal: &str,
    ) -> Result<Vec<u8>, RegistryError> {
        self.member_name_tx(|tx| {
            let state = MemberNameSync::read(tx)?;
            if state.last_seen_callosum_name.as_deref() == Some(callosum_name) {
                return Ok(());
            }
            if state.display_name.as_deref() != Some(callosum_name) {
                let author = state.author.ok_or_else(|| {
                    domain(
                        "self_author_unknown",
                        "this member has not learned its own author",
                    )
                })?;
                let name = crate::shared_entry::MemberName {
                    author,
                    display_name: callosum_name.into(),
                };
                write_member_name(tx, &name, principal)?;
            }
            Ok(record_callosum_name(tx, callosum_name)?)
        })?;
        Ok(member_name_reply(callosum_name))
    }

    fn member_name_tx(
        &self,
        write: impl FnOnce(&Transaction<'_>) -> Result<(), RegistryError>,
    ) -> Result<(), RegistryError> {
        let error = std::cell::RefCell::new(None);
        self.with_where_changes(|tx| {
            write(tx).map_err(|cause| {
                let sql_error = invalid_entry(&cause.to_string());
                *error.borrow_mut() = Some(cause);
                sql_error
            })
        })
        .map_err(|cause| error.into_inner().unwrap_or(RegistryError::Store(cause)))
    }

    /// Install all snapshot parts atomically, preserving each part's authorship
    /// and original body for audit. The merged entry remains in replay's format.
    pub fn apply_remote_snapshot(
        &self,
        entries: &[RemoteEntry],
        self_author: Option<&str>,
    ) -> Result<i64, RegistryError> {
        self.install_snapshot(entries, self_author, None)
    }

    pub fn apply_hub_remote_snapshot(
        &self,
        entries: &[RemoteEntry],
        writer_episodes: &[u64],
        wire_entries: &[Vec<u8>],
    ) -> Result<i64, RegistryError> {
        if entries.len() != writer_episodes.len() || entries.len() != wire_entries.len() {
            return Err(domain(
                "apply_failed",
                "snapshot transport metadata is incomplete",
            ));
        }
        self.install_snapshot(entries, None, Some((writer_episodes, wire_entries)))
    }

    fn install_snapshot(
        &self,
        entries: &[RemoteEntry],
        self_author: Option<&str>,
        hub: Option<(&[u64], &[Vec<u8>])>,
    ) -> Result<i64, RegistryError> {
        let parts = entries
            .iter()
            .map(snapshot_part)
            .collect::<Result<Vec<_>, _>>()?;
        let supersedes = snapshot_supersedes_through(entries)?.is_some();
        let first = parts
            .first()
            .ok_or_else(|| domain("apply_failed", "empty snapshot"))?;
        if first.parts != parts.len() as u64
            || parts.iter().enumerate().any(|(i, part)| {
                part.snapshot_id != first.snapshot_id
                    || part.parts != first.parts
                    || part.part != i as u64 + 1
            })
        {
            return Err(domain(
                "apply_failed",
                "snapshot parts are not complete and ordered",
            ));
        }
        let mut merged = ProjectEntry {
            op: "shared.snapshot".into(),
            tables: Default::default(),
            agents: vec![],
            member_name: None,
            member_box: None,
            requesting_agent_id: None,
            authorization: None,
        };
        for (part, entry) in parts.into_iter().zip(entries) {
            if part.member_name.is_some() {
                merged.member_name = part.member_name;
            }
            if part.member_box.is_some() {
                merged.member_box = part.member_box;
            }
            for (table, mut changes) in part.tables {
                if !changes.delete.is_empty() {
                    return Err(domain("apply_failed", "snapshot cannot delete rows"));
                }
                if table == crate::catalog_auto_updates::SWITCH_TABLE {
                    // A standalone journal position cannot be used to compare
                    // switch reads from two different computers.
                    for row in &mut changes.upsert {
                        if let Some(position) = row.get_mut("log_position") {
                            *position = json!(entry.position);
                        }
                    }
                }
                merged
                    .tables
                    .entry(table)
                    .or_default()
                    .upsert
                    .extend(changes.upsert);
            }
            merged.agents.extend(part.agents);
        }
        let empty = ProjectEntry {
            op: "shared.snapshot".into(),
            tables: Default::default(),
            agents: vec![],
            member_name: None,
            member_box: None,
            requesting_agent_id: None,
            authorization: None,
        };
        let error = std::cell::RefCell::new(None);
        self.with_where_changes(|tx| {
            let mut install = || -> rusqlite::Result<i64> {
                let position: i64 = tx.query_row(
                    "SELECT last_applied_position FROM identity_log_state WHERE id=1",
                    [],
                    |r| r.get(0),
                )?;
                if entries
                    .iter()
                    .enumerate()
                    .any(|(i, entry)| entry.position != position + i as i64 + 1)
                {
                    return Err(decode_error(serde_json::Error::io(std::io::Error::other(
                        "snapshot positions are not contiguous",
                    ))));
                }
                // Run the same image validation before inserting any journal row.
                merged.validate(tx)?;
                if supersedes {
                    let had_name: bool = tx.query_row(
                        "SELECT EXISTS(SELECT 1 FROM member_name WHERE author=?1)",
                        [&entries[0].author],
                        |r| r.get(0),
                    )?;
                    if had_name && merged.member_name.is_none() {
                        return Err(invalid_entry(
                            "supersede invariant: snapshot drops member name",
                        ));
                    }
                    if merged.member_box.is_none()
                        && crate::member_box::lookup(tx, Some(&entries[0].author))?.is_some()
                    {
                        return Err(invalid_entry(
                            "supersede invariant: snapshot drops member box",
                        ));
                    }
                    let before = crate::shared_entry::SharedState::capture(tx)?;
                    let history = stored_agent_entries(tx)?;
                    validate_agent_extension(&history, &merged.agents).map_err(|cause| {
                        decode_error(serde_json::Error::io(std::io::Error::other(format!(
                            "supersede invariant: {cause} at position {}",
                            entries.last().unwrap().position
                        ))))
                    })?;
                    // Deleting every shared row the snapshot lacks is safe
                    // only because catch-up already re-read log entries
                    // 1..supersedes_through and refused unless every one has
                    // this snapshot's author. So these rows can only have
                    // come from that same machine, never from another.
                    merged.delete_absent(tx, &before)?;
                    merged.agents.sort_by(|a, b| {
                        (a.row.status == "live", &a.agent_id)
                            .cmp(&(b.row.status == "live", &b.agent_id))
                    });
                    for agent in &mut merged.agents {
                        agent.claims.sort_by_key(|claim| claim.claim_id);
                    }
                    // Only added or changed agents get an `agent.import`
                    // journal row. An unchanged agent would otherwise reach
                    // core again through `agent.changes` for no reason.
                    merged.agents.retain(|agent| {
                        !history
                            .iter()
                            .any(|old| old.row == agent.row && old.claims == agent.claims)
                    });
                }
                let mut seq = 0;
                for (i, entry) in entries.iter().enumerate() {
                    let replay_entry = RemoteEntry {
                        position: entry.position,
                        entry_id: entry.entry_id.clone(),
                        author: entry.author.clone(),
                        signer: entry.signer.clone(),
                        key_id: entry.key_id.clone(),
                        envelope_version: entry.envelope_version,
                        kind: entry.kind.clone(),
                        entry: canonical_bytes(if i == 0 { &merged } else { &empty }),
                    };
                    seq = apply(tx, &replay_entry, self.store_folder(), false)?;
                    if let Some((episodes, bytes)) = hub {
                        crate::hub_store::record_log_writer(tx, entry, episodes[i])?;
                        crate::hub_store::retain_hub_log_entry(tx, entry.position, &bytes[i])?;
                    }
                    let payload: String = tx.query_row(
                        "SELECT payload_json FROM registry_journal WHERE seq=?1",
                        [seq],
                        |r| r.get(0),
                    )?;
                    let mut payload: Value =
                        serde_json::from_str(&payload).map_err(decode_error)?;
                    // Keep the original multipart body alongside the merged bytes
                    // used by replay; no transport dependency is needed to audit it.
                    payload["snapshot_part"] =
                        serde_json::from_slice(&entry.entry).map_err(decode_error)?;
                    tx.execute(
                        "UPDATE registry_journal SET payload_json=?1 WHERE seq=?2",
                        params![String::from_utf8(canonical_bytes(&payload)).unwrap(), seq],
                    )?;
                }
                learn_identity(tx, self_author)?;
                Ok(seq)
            };
            install().inspect_err(|cause| *error.borrow_mut() = Some(cause.to_string()))
        })
        .map_err(|cause| {
            domain(
                "apply_failed",
                error.into_inner().unwrap_or_else(|| cause.to_string()),
            )
        })
    }

    /// Commit one complete change or assembled snapshot. A failure rolls back
    /// projection, journal and applied position together. Multipart buffering
    /// belongs to the coordinator, which must pass only a complete snapshot.
    pub fn apply_remote_entry(
        &self,
        entry: &RemoteEntry,
        self_author: Option<&str>,
    ) -> Result<i64, RegistryError> {
        self.apply_remote_entry_with_writer(entry, self_author, None)
    }

    pub fn apply_hub_remote_entry(
        &self,
        entry: &RemoteEntry,
        writer_ep: u64,
        bytes: &[u8],
    ) -> Result<i64, RegistryError> {
        self.apply_remote_entry_with_writer(entry, None, Some((writer_ep, bytes)))
    }

    fn apply_remote_entry_with_writer(
        &self,
        entry: &RemoteEntry,
        self_author: Option<&str>,
        hub: Option<(u64, &[u8])>,
    ) -> Result<i64, RegistryError> {
        let bindings = if hub.is_some() {
            self.check_hub_bindings(entry)?
        } else {
            vec![]
        };
        let error = std::cell::RefCell::new(None);
        let result = self.with_where_changes(|tx| {
            (|| {
                let seq = apply(tx, entry, self.store_folder(), hub.is_some())?;
                if let Some((episode, bytes)) = hub {
                    crate::hub_store::record_log_writer(tx, entry, episode)?;
                    crate::hub_store::retain_hub_log_entry(tx, entry.position, bytes)?;
                    crate::pending::apply_hub_local(tx, entry, &bindings)?;
                }
                learn_identity(tx, self_author)?;
                Ok(seq)
            })()
            .inspect_err(|cause: &rusqlite::Error| {
                *error.borrow_mut() = Some(cause.to_string());
            })
        });
        result.map_err(|cause| {
            domain(
                "apply_failed",
                error.into_inner().unwrap_or_else(|| cause.to_string()),
            )
        })
    }
}

pub(crate) fn learn_identity(
    tx: &Transaction<'_>,
    self_author: Option<&str>,
) -> rusqlite::Result<()> {
    if let Some(author) = self_author {
        crate::claim_cache::learn_self_author(tx, author, crate::now_unix_millis())?;
    }
    Ok(())
}

/// Apply `entry` inside a savepoint and roll it back, so the caller learns
/// whether every fleet member could apply it without changing anything.
pub(crate) fn preview_entry(
    tx: &Transaction<'_>,
    entry: &RemoteEntry,
    store_folder: &std::path::Path,
) -> rusqlite::Result<Result<(), String>> {
    tx.execute_batch("SAVEPOINT remote_entry_preview")?;
    let outcome = apply(tx, entry, store_folder, false)
        .map(|_| ())
        .map_err(|e| e.to_string());
    tx.execute_batch(
        "ROLLBACK TO remote_entry_preview; RELEASE remote_entry_preview; PRAGMA defer_foreign_keys=OFF;",
    )?;
    Ok(outcome)
}

/// This machine's own journal row for a log entry, written since the last
/// store adoption. The `registry_journal_entry_id` and `registry_journal_adopt`
/// indexes serve it; a plan test keeps it so.
pub(crate) const OWN_ENTRY_SQL: &str = "SELECT seq FROM registry_journal WHERE entry_id=?1 AND origin='here' AND seq > COALESCE((SELECT MAX(seq) FROM registry_journal WHERE op='store.adopt'),0)";

fn apply(
    tx: &Transaction<'_>,
    entry: &RemoteEntry,
    store_folder: &std::path::Path,
    hub: bool,
) -> rusqlite::Result<i64> {
    let invalid = |message: &str| {
        rusqlite::Error::ToSqlConversionFailure(Box::new(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            message,
        )))
    };
    if entry.envelope_version != ENVELOPE_VERSION {
        return Err(invalid("unknown envelope_version"));
    }
    let membership = crate::hub_store::MEMBERSHIP_OPS.contains(&entry.kind.as_str());
    if !membership && !matches!(entry.kind.as_str(), "change" | "snapshot") {
        return Err(invalid("unknown entry kind"));
    }
    let value: Value = serde_json::from_slice(&entry.entry).map_err(decode_error)?;
    let decoded = if membership {
        let base: Option<i64> = tx.query_row(
            "SELECT hub_log_base FROM identity_log_state WHERE id=1",
            [],
            |r| r.get(0),
        )?;
        if base.is_none_or(|base| entry.position <= base) || !value.is_object() {
            return Err(invalid("invalid hub membership entry"));
        }
        Decoded::Membership(value)
    } else {
        let op = value
            .get("op")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("missing entry op"))?;
        match (entry.kind.as_str(), op) {
            ("change", "project.shared" | crate::UNPLACE_PROJECT_OP)
            | ("snapshot", "shared.snapshot") => {
                let project: ProjectEntry = serde_json::from_value(value).map_err(decode_error)?;
                project.validate(tx)?;
                if let Some(changes) = project.tables.get("project_pack") {
                    for row in &changes.upsert {
                        crate::project_pack::validate_snapshot_row(row, Some(store_folder))?;
                    }
                }
                if project
                    .member_name
                    .as_ref()
                    .is_some_and(|name| name.author != entry.author)
                {
                    return Err(invalid("snapshot names another author"));
                }
                if project
                    .member_box
                    .as_ref()
                    .is_some_and(|row| row.author != entry.author)
                {
                    return Err(invalid("snapshot sets box of another author"));
                }
                // A project.shared entry can carry full agent rows too; check
                // them as strictly as an agent.* entry that changes them.
                if project.op == "project.shared" {
                    for agent in &project.agents {
                        check_agent_entry(tx, agent)?;
                    }
                }
                Decoded::Project(project)
            }
            ("change", "member.set_name") => {
                let member: crate::shared_entry::MemberNameEntry =
                    serde_json::from_value(value).map_err(decode_error)?;
                member.name.validate()?;
                if member.name.author != entry.author {
                    return Err(invalid("member name author differs from log author"));
                }
                Decoded::Member(member.name)
            }
            ("change", "member.set_box") => {
                Decoded::MemberBox(crate::member_box::decode(value, Some(&entry.author))?)
            }
            ("change", crate::folder_presence::OP) => {
                let presence: crate::folder_presence::PresenceEntry =
                    serde_json::from_value(value).map_err(decode_error)?;
                if presence.machine != entry.author {
                    return Err(invalid("folder presence machine differs from log author"));
                }
                presence.validate()?;
                Decoded::FolderPresence(presence)
            }
            ("change", "catalog.pin") => Decoded::RetiredPins(value),
            ("change", op) if crate::mail_assignments::OPS.contains(&op) => {
                let change: crate::mail_assignments::MailMutation =
                    serde_json::from_slice(&entry.entry).map_err(decode_error)?;
                change.check_author(&entry.author)?;
                Decoded::Mail(Box::new(change))
            }
            ("change", crate::catalog_cutover::OP) => {
                Decoded::CatalogCutover(serde_json::from_value(value).map_err(decode_error)?)
            }
            ("change", crate::project_pack::SET_OP) => {
                let pack: crate::project_pack::PackEntry =
                    serde_json::from_value(value).map_err(decode_error)?;
                Decoded::ProjectPack(pack)
            }
            ("change", crate::project_pack::defaults::ENTRY_OP) => {
                Decoded::ProjectDefaults(serde_json::from_value(value).map_err(decode_error)?)
            }
            ("change", crate::catalog_install_target::SET_OP) => {
                let pins: crate::catalog_install_target::InstallPinSet =
                    serde_json::from_value(value).map_err(decode_error)?;
                pins.selection.digest()?;
                if pins
                    .automatic_audit
                    .iter()
                    .any(|row| row.computer != entry.author)
                    || pins
                        .automatic_tried
                        .iter()
                        .any(|row| row.computer.as_deref() != Some(entry.author.as_str()))
                {
                    return Err(invalid(
                        "automatic update history differs from its log author",
                    ));
                }
                Decoded::InstallPins(pins)
            }
            ("change", crate::catalog_use::ENTRY_OP) => {
                Decoded::CatalogUse(serde_json::from_value(value).map_err(decode_error)?)
            }
            ("change", crate::catalog_remove::OP) => {
                let remove: crate::catalog_remove::Entry =
                    serde_json::from_value(value).map_err(decode_error)?;
                if remove
                    .automatic_tried
                    .iter()
                    .any(|row| row.computer.as_deref() != Some(entry.author.as_str()))
                {
                    return Err(invalid(
                        "automatic update history differs from its log author",
                    ));
                }
                Decoded::CatalogRemove(remove)
            }
            ("change", "user.set") => {
                let user: crate::user_profile::UserEntry =
                    serde_json::from_value(value).map_err(decode_error)?;
                user.validate(tx).map_err(crate::user_profile::sql_error)?;
                Decoded::User(user)
            }
            ("change", crate::catalog_auto_updates::SET_OP) => {
                let setting: crate::catalog_auto_updates::SwitchEntry =
                    serde_json::from_value(value).map_err(decode_error)?;
                if setting.changed_on != entry.author || setting.log_position != entry.position {
                    return Err(invalid(
                        "automatic updates setting differs from its log envelope",
                    ));
                }
                Decoded::AutoUpdates(setting)
            }
            ("change", crate::catalog_auto_updates::TRIED_OP) => {
                let tried: crate::catalog_auto_updates::TriedEntry =
                    serde_json::from_value(value).map_err(decode_error)?;
                if tried
                    .records
                    .iter()
                    .any(|row| row.computer.as_deref() != Some(entry.author.as_str()))
                {
                    return Err(invalid(
                        "automatic update failure differs from its log author",
                    ));
                }
                Decoded::AutoUpdateTried(tried)
            }
            ("change", op) if AGENT_OPS.contains(&op) => {
                let agent: AgentChangeEntry =
                    serde_json::from_value(value).map_err(decode_error)?;
                check_agent_entry(tx, &agent)?;
                Decoded::Agent(Box::new(agent))
            }
            _ => return Err(invalid("unknown entry op or kind/op mismatch")),
        }
    };
    let position: i64 = tx.query_row(
        "SELECT last_applied_position FROM identity_log_state WHERE id=1",
        [],
        |r| r.get(0),
    )?;
    if entry.position != position + 1 {
        return Err(invalid("entry is not the next log position"));
    }
    let own: Option<i64> = tx
        .query_row(OWN_ENTRY_SQL, [&entry.entry_id], |r| r.get(0))
        .optional()?;
    let seq = if let Some(seq) = own {
        seq
    } else {
        // Bootstrap identities can refer to another identity restored later in
        // the same snapshot. Validate those references against the final state.
        tx.execute_batch("PRAGMA defer_foreign_keys=ON;")?;
        match decoded {
            Decoded::Mail(change) => {
                change.restore(tx)?;
                let payload = json!({"entry":change,"signer":entry.signer,"key_id":entry.key_id});
                let seq = append(
                    tx,
                    change.op(),
                    &payload,
                    "log",
                    None,
                    change.time(),
                    "entorhinal",
                )?;
                tag(tx, seq, entry, &payload)?;
                seq
            }
            Decoded::FolderPresence(presence) => {
                let payload = json!({"entry":presence});
                let seq = append(
                    tx,
                    crate::folder_presence::OP,
                    &payload,
                    "log",
                    None,
                    0,
                    "entorhinal",
                )?;
                presence.apply(tx)?;
                tag(tx, seq, entry, &payload)?;
                seq
            }
            Decoded::Membership(body) => {
                let payload = json!({"position":entry.position,"author":entry.author,"signer":entry.signer,"key_id":entry.key_id});
                let seq = append(tx, &entry.kind, &payload, "log", None, 0, "entorhinal")?;
                crate::hub_store::replay_membership(tx, &entry.kind, &body, entry.position)?;
                tag(tx, seq, entry, &payload)?;
                seq
            }
            Decoded::User(user) => {
                let payload = json!({"entry":user});
                let seq = append(
                    tx,
                    "user.set",
                    &payload,
                    user.actor.as_deref().unwrap_or("log"),
                    None,
                    0,
                    &user.principal,
                )?;
                user.restore(tx)?;
                tag(tx, seq, entry, &payload)?;
                seq
            }
            Decoded::AutoUpdates(setting) => {
                let payload = json!({"entry":setting});
                let seq = append(
                    tx,
                    crate::catalog_auto_updates::SET_OP,
                    &payload,
                    "log",
                    None,
                    0,
                    "entorhinal",
                )?;
                setting.restore(tx)?;
                tag(tx, seq, entry, &payload)?;
                seq
            }
            Decoded::AutoUpdateTried(tried) => {
                let payload = json!({"entry":tried});
                let seq = append(
                    tx,
                    crate::catalog_auto_updates::TRIED_OP,
                    &payload,
                    "log",
                    None,
                    0,
                    "entorhinal",
                )?;
                tried.restore(tx)?;
                tag(tx, seq, entry, &payload)?;
                seq
            }
            Decoded::RetiredPins(pins) => {
                let payload = json!({"entry":pins});
                let seq = append(tx, "catalog.pin", &payload, "log", None, 0, "entorhinal")?;
                tag(tx, seq, entry, &payload)?;
                seq
            }
            Decoded::CatalogCutover(cutover) => {
                let payload = json!({"entry":cutover});
                let seq = append(
                    tx,
                    crate::catalog_cutover::OP,
                    &payload,
                    "log",
                    None,
                    0,
                    "entorhinal",
                )?;
                cutover.apply(tx)?;
                tag(tx, seq, entry, &payload)?;
                seq
            }
            Decoded::InstallPins(pins) => {
                let payload = json!({"entry":pins});
                let seq = append(
                    tx,
                    crate::catalog_install_target::SET_OP,
                    &payload,
                    "log",
                    None,
                    0,
                    "entorhinal",
                )?;
                pins.apply(tx)?;
                tag(tx, seq, entry, &payload)?;
                seq
            }
            Decoded::ProjectPack(pack) => {
                pack.check_held_manifest(store_folder)?;
                let payload = json!({"entry":pack});
                let seq = append(
                    tx,
                    crate::project_pack::SET_OP,
                    &payload,
                    &pack.set_by,
                    None,
                    pack.set_at_ms,
                    "entorhinal",
                )?;
                pack.restore(tx)?;
                tag(tx, seq, entry, &payload)?;
                seq
            }
            Decoded::ProjectDefaults(defaults) => {
                let payload = json!({"entry":defaults});
                let seq = append(
                    tx,
                    crate::project_pack::defaults::ENTRY_OP,
                    &payload,
                    "log",
                    None,
                    0,
                    "entorhinal",
                )?;
                defaults.apply(tx)?;
                tag(tx, seq, entry, &payload)?;
                seq
            }
            Decoded::CatalogUse(uses) => {
                let payload = json!({"entry":uses});
                let seq = append(
                    tx,
                    crate::catalog_use::ENTRY_OP,
                    &payload,
                    "log",
                    None,
                    0,
                    "entorhinal",
                )?;
                uses.apply(tx)?;
                tag(tx, seq, entry, &payload)?;
                seq
            }
            Decoded::CatalogRemove(remove) => {
                let payload = json!({"entry":remove});
                let seq = append(
                    tx,
                    crate::catalog_remove::OP,
                    &payload,
                    "log",
                    None,
                    0,
                    "entorhinal",
                )?;
                remove.apply(tx)?;
                tag(tx, seq, entry, &payload)?;
                seq
            }
            Decoded::Project(project) => {
                if project.op == "shared.snapshot" {
                    for mut agent in project.agents.clone() {
                        let agent_seq = append(
                            tx,
                            "agent.import",
                            &json!({}),
                            "log",
                            None,
                            agent.row.updated_at_ms,
                            "entorhinal",
                        )?;
                        agent.seq = agent_seq;
                        let payload = json!({"entry": agent});
                        crate::agent::replay_agent_entry(tx, "agent.import", &payload)?;
                        tx.execute(
                            "UPDATE registry_journal SET payload_json=?1 WHERE seq=?2",
                            params![payload.to_string(), agent_seq],
                        )?;
                    }
                    let marked: bool = tx.query_row(
                        "SELECT EXISTS(SELECT 1 FROM registry_journal WHERE op='agent.cutover')",
                        [],
                        |r| r.get(0),
                    )?;
                    if !marked {
                        append(
                            tx,
                            "agent.cutover",
                            &json!({}),
                            "log",
                            None,
                            0,
                            "entorhinal",
                        )?;
                    }
                }
                if project.op == "project.shared" && !project.agents.is_empty() {
                    apply_carried(tx, &project, entry)?
                } else {
                    let seq = append(
                        tx,
                        &project.op,
                        &json!({}),
                        "log",
                        None,
                        project_apply_time(&project),
                        "entorhinal",
                    )?;
                    // Root-key releases arrive in this shared delta. Applying
                    // it also clears obsolete local key mappings, without
                    // removing the receiving machine's checkout registrations.
                    project.apply(tx, seq)?;
                    tag(
                        tx,
                        seq,
                        entry,
                        &json!({"signer":entry.signer,"key_id":entry.key_id}),
                    )?;
                    seq
                }
            }
            Decoded::Agent(agent) => {
                if hub && agent.op == crate::agent::retirement::DISPOSE {
                    crate::pending::report_retirement_mail_removal(tx, entry, &agent.agent_id)?;
                }
                let (seq, payload) = install_agent(tx, *agent, entry)?;
                // The journal payload, which `agent.changes` serves, carries
                // this machine's own seq. The bytes received from the log are
                // stored alongside it unchanged, for audit and so replay
                // restores exactly what was received.
                tag(tx, seq, entry, &payload)?;
                seq
            }
            Decoded::MemberBox(row) => {
                let seq = append(
                    tx,
                    "member.set_box",
                    &json!({}),
                    "log",
                    None,
                    0,
                    "entorhinal",
                )?;
                row.restore(tx)?;
                tag(
                    tx,
                    seq,
                    entry,
                    &json!({"signer":entry.signer,"key_id":entry.key_id}),
                )?;
                seq
            }
            Decoded::Member(name) => {
                let seq = append(
                    tx,
                    "member.set_name",
                    &json!({}),
                    "log",
                    None,
                    0,
                    "entorhinal",
                )?;
                name.restore(tx)?;
                tag(
                    tx,
                    seq,
                    entry,
                    &json!({"signer":entry.signer,"key_id":entry.key_id}),
                )?;
                seq
            }
        }
    };
    tx.execute("UPDATE identity_log_state SET last_applied_position=?1,last_seen_head=MAX(last_seen_head,?1) WHERE id=1", [entry.position])?;
    // Foreign-key checks are deferred while rows are installed, so a violation
    // would otherwise surface only at commit, as a generic SQLite error. Check
    // now, so a received entry that leaves dangling references is refused with
    // the same `apply_failed` error as any other invalid entry. SQLite counts
    // the transaction's unresolved violations, which is exactly what the
    // commit refuses on, so reading that count costs nothing per stored row.
    if deferred_foreign_key_violations(tx)? > 0 {
        return Err(invalid("shared after-image violates a foreign key"));
    }
    Ok(seq)
}

/// The open transaction's unresolved foreign-key violations: the count SQLite
/// checks when it commits. Zero means the commit cannot fail on a foreign key.
/// rusqlite has no safe wrapper for `sqlite3_db_status`.
#[allow(unsafe_code)]
fn deferred_foreign_key_violations(conn: &rusqlite::Connection) -> rusqlite::Result<i32> {
    use rusqlite::ffi;
    let (mut current, mut highwater) = (0, 0);
    // SAFETY: `conn` is borrowed for the whole call, so its handle stays open,
    // and SQLite only writes the two counters into these locals.
    let code = unsafe {
        ffi::sqlite3_db_status(
            conn.handle(),
            ffi::SQLITE_DBSTATUS_DEFERRED_FKS,
            &mut current,
            &mut highwater,
            0,
        )
    };
    if code != ffi::SQLITE_OK {
        return Err(rusqlite::Error::SqliteFailure(ffi::Error::new(code), None));
    }
    Ok(current)
}

use rusqlite::OptionalExtension;

fn tag(
    tx: &Transaction<'_>,
    seq: i64,
    entry: &RemoteEntry,
    payload: &Value,
) -> rusqlite::Result<()> {
    tx.execute("UPDATE registry_journal SET payload_json=?1,stream='shared',origin='log',entry_id=?2,log_position=?3,entry=?4 WHERE seq=?5", params![String::from_utf8(canonical_bytes(payload)).unwrap(),entry.entry_id,entry.position,entry.entry,seq])?;
    Ok(())
}

fn invalid_entry(message: &str) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        message,
    )))
}

/// Checks a received agent after-image, whether it came on its own or inside
/// a `project.shared` entry: the row must be consistent with the entry, and
/// every claim must belong to that agent, both as received and as stored
/// (claim replay updates an existing claim id without changing its owner).
fn check_agent_entry(tx: &Transaction<'_>, agent: &AgentChangeEntry) -> rusqlite::Result<()> {
    if agent.agent_id != agent.row.agent_id || agent.agent_generation != agent.row.agent_generation
    {
        return Err(invalid_entry("inconsistent agent after-image"));
    }
    for claim in &agent.claims {
        let owner: Option<String> = tx
            .query_row(
                "SELECT agent_id FROM agent_name_claim WHERE claim_id=?1",
                [claim.claim_id],
                |r| r.get(0),
            )
            .optional()?;
        if claim.agent_id != agent.agent_id || owner.is_some_and(|owner| owner != agent.agent_id) {
            return Err(invalid_entry("agent entry changes another agent's claim"));
        }
    }
    Ok(())
}

/// Journals a received agent change under this machine's next seq, installs
/// it and checks that a live agent keeps exactly one active claim and a gone
/// one none. Returns the seq and the journal payload `agent.changes` serves.
fn install_agent(
    tx: &Transaction<'_>,
    mut agent: AgentChangeEntry,
    entry: &RemoteEntry,
) -> rusqlite::Result<(i64, Value)> {
    let seq = append(
        tx,
        &agent.op,
        &json!({}),
        "log",
        None,
        agent.row.updated_at_ms,
        "entorhinal",
    )?;
    agent.seq = seq;
    let payload = json!({"entry":agent,"signer":entry.signer,"key_id":entry.key_id});
    crate::agent::replay_agent_entry(tx, &agent.op, &payload)?;
    let active = crate::agent::load_claims(tx, &agent.agent_id)?
        .iter()
        .filter(|claim| claim.released_at_ms.is_none())
        .count();
    if active != usize::from(agent.row.status == "live") {
        return Err(invalid_entry(
            "agent after-image has an invalid active claim count",
        ));
    }
    Ok((seq, payload))
}

/// Applies a `project.shared` entry that carries agents: the project row first
/// when the entry changes project tables, then one row per agent in wire order,
/// so this machine's `agent.changes` serves them too. A handover puts the new
/// head first, before any report's supervisor foreign key refers to it.
/// The project row, the create row, or (for a batch of edits only) the last
/// agent row records the entry. Rebuild uses that entry, not the other received
/// rows, which are kept to serve the change feed.
fn apply_carried(
    tx: &Transaction<'_>,
    project: &ProjectEntry,
    entry: &RemoteEntry,
) -> rusqlite::Result<i64> {
    let mut tagged = None;
    let creates_head = project
        .agents
        .first()
        .is_some_and(|agent| agent.op == "agent.create");
    if !project.tables.is_empty() {
        let seq = append(
            tx,
            &project.op,
            &json!({}),
            "log",
            None,
            project_apply_time(project),
            "entorhinal",
        )?;
        project.apply(tx, seq)?;
        tagged = Some((seq, json!({"signer":entry.signer,"key_id":entry.key_id})));
    }
    for agent in &project.agents {
        let (seq, payload) = install_agent(tx, agent.clone(), entry)?;
        tx.execute(
            "UPDATE registry_journal SET payload_json=?1,origin='log' WHERE seq=?2",
            params![String::from_utf8(canonical_bytes(&payload)).unwrap(), seq],
        )?;
        // The create row identifies the creator for the initial residence claim
        // and recovers the create reply if that claim's acknowledgement is lost.
        if project.tables.is_empty() && (!creates_head || agent.op == "agent.create") {
            tagged = Some((seq, payload));
        }
    }
    let (seq, payload) = tagged.expect("a carrying entry has tables or agents");
    tag(tx, seq, entry, &payload)?;
    Ok(seq)
}

fn project_apply_time(project: &ProjectEntry) -> i64 {
    // A project deletion in a shared update has no event time of its
    // own. Record when it lands on this computer so removal reads and replay
    // use the same local wall clock, including on the computer that sent it.
    if project.op == "project.shared"
        && project
            .tables
            .get("project")
            .is_some_and(|changes| !changes.delete.is_empty())
    {
        crate::now_unix_millis()
    } else {
        0
    }
}

#[cfg(test)]
mod tests {
    mod head_handover_tests;

    use super::*;
    use crate::{
        mutations::tests::Fixture,
        shared_entry::{SharedState, TableChanges},
        *,
    };
    use std::{collections::BTreeMap, sync::mpsc, thread, time::Duration};

    fn enable(f: &Fixture) {
        f.store
            .apply_entry("identity_log.enable", "{}", "test", None, |tx| {
                tx.execute("UPDATE identity_log_state SET state='enabled'", [])?;
                Ok(())
            })
            .unwrap();
    }

    const SELF: &str = "01010101010101010101010101010101";

    /// A sharing store that knows its own author and whose hub log starts at 1.
    fn naming_store(label: &str) -> Fixture {
        let f = Fixture::new(label);
        f.store
            .apply_entry("identity_log.enable", "{}", "test", None, |tx| {
                tx.execute(
                    "UPDATE identity_log_state SET state='enabled',hub_log_base=0",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        f.store.learn_verified_self_author(SELF, 1).unwrap();
        f
    }

    fn sync_state(f: &Fixture) -> (Option<String>, Option<String>) {
        let state = f.store.member_name_sync().unwrap();
        (state.display_name, state.last_seen_callosum_name)
    }

    fn names(display: Option<&str>, seen: Option<&str>) -> (Option<String>, Option<String>) {
        (display.map(str::to_owned), seen.map(str::to_owned))
    }

    fn sql(f: &Fixture, sql: &str) {
        f.store
            .db
            .with_conn_fenced(|tx| tx.execute_batch(sql))
            .unwrap();
    }

    const REFUSE_SEEN: &str = "CREATE TRIGGER refuse_seen BEFORE INSERT ON member_name_sync
        BEGIN SELECT RAISE(ABORT,'seen refused'); END;";

    #[test]
    fn member_name_sync_hub_apply_saves_name_and_seen_name_together() {
        use crate::hub_store::{HubAttemptSend, HubAttemptWrite};
        let f = naming_store("member-name-hub-apply");
        let body = json!({"op":"member.set_name","author":SELF,"display_name":"Studio"});
        let entry = envelope(1, &body, false);
        let local = HubContinuation::prepare(
            &f.store,
            &entry.entry_id,
            1,
            json!({"result":{}}),
            None,
            None,
            None,
        )
        .unwrap()
        .with_callosum_name(Some("MacBook".into()));
        let write = HubAttemptWrite {
            request_key: "rename".into(),
            params_digest: "digest".into(),
            key: "ck.fleet.idlog".into(),
            expected: 0,
            value: vec![],
            step: "local:member.set_name".into(),
        };
        let send = HubAttemptSend {
            op_id: entry.entry_id.clone(),
            sent_at_ms: 1,
            process: "test".into(),
        };
        assert!(f
            .store
            .persist_hub_attempt_with_local(&write, &send, None, Some(&local))
            .unwrap());

        sql(&f, REFUSE_SEEN);
        assert!(f
            .store
            .apply_hub_remote_entry(&entry, 0, b"fixture")
            .is_err());
        assert_eq!(sync_state(&f), names(None, None));
        assert_eq!(
            f.store.identity_log_status().unwrap().last_applied_position,
            0
        );

        sql(&f, "DROP TRIGGER refuse_seen;");
        f.store
            .apply_hub_remote_entry(&entry, 0, b"fixture")
            .unwrap();
        assert_eq!(sync_state(&f), names(Some("Studio"), Some("MacBook")));
        let journaled: i64 = f
            .store
            .read(|c| {
                c.query_row(
                    "SELECT COUNT(*) FROM registry_journal WHERE payload_json LIKE '%MacBook%'
                       OR CAST(entry AS TEXT) LIKE '%MacBook%'",
                    [],
                    |r| r.get(0),
                )
            })
            .unwrap();
        assert_eq!(
            journaled, 0,
            "Callosum's name must stay out of the shared history"
        );
        assert!(f.store.verify().unwrap().ok);
        assert!(f.store.rebuild().unwrap().replay.ok);
        assert_eq!(sync_state(&f), names(Some("Studio"), Some("MacBook")));
    }

    #[test]
    fn member_name_sync_local_commit_is_atomic_and_follows_the_latest_change() {
        let f = naming_store("member-name-local-commit");
        let named = |name: &str| crate::shared_entry::MemberName {
            author: SELF.into(),
            display_name: name.into(),
        };
        sql(&f, REFUSE_SEEN);
        assert!(f.store.sync_member_name("MacBook", "test").is_err());
        assert!(f
            .store
            .set_member_name_seen(named("Studio"), Some("MacBook"), "test")
            .is_err());
        assert_eq!(sync_state(&f), names(None, None));
        sql(&f, "DROP TRIGGER refuse_seen;");

        f.store.sync_member_name("MacBook", "test").unwrap();
        assert_eq!(sync_state(&f), names(Some("MacBook"), Some("MacBook")));

        // The operator's name holds while Callosum still reports the old one.
        f.store
            .set_member_name_seen(named("Studio"), Some("MacBook"), "test")
            .unwrap();
        let generation = f.store.generation().unwrap();
        f.store.sync_member_name("MacBook", "test").unwrap();
        assert_eq!(sync_state(&f), names(Some("Studio"), Some("MacBook")));

        // A name the machine already has is only recorded as seen.
        f.store.sync_member_name("Studio", "test").unwrap();
        assert_eq!(sync_state(&f), names(Some("Studio"), Some("Studio")));
        assert_eq!(f.store.generation().unwrap(), generation);

        // Without an answer from Callosum the last seen name is left alone.
        f.store.set_member_name(named("Desk"), "test").unwrap();
        assert_eq!(sync_state(&f), names(Some("Desk"), Some("Studio")));
        assert!(f.store.verify().unwrap().ok);
    }

    #[test]
    fn historical_migration_marker_survives_verify_and_rebuild_without_leaking_to_feeds() {
        let f = Fixture::new("switch-marker-rebuild");
        enable(&f);
        let before = f.store.generation().unwrap();
        let body = json!({"op":"log.migrated","hub":true,"migration_id":"ab".repeat(16),
            "excluded":[],"roles":[],"tables_digest":"cd".repeat(32)});
        let entry = envelope(1, &body, false);
        // Seed the archived journal row directly; current writers no longer accept the marker.
        let seq = f.store.with_where_changes(|tx| {
            let payload = json!({"entry":body,"author":entry.author});
            let seq = append(tx, "log.migrated", &payload, "log", None, 0, "entorhinal")?;
            tag(tx, seq, &entry, &payload)?;
            tx.execute("UPDATE identity_log_state SET last_applied_position=1,last_seen_head=1 WHERE id=1", [])?;
            Ok(seq)
        }).unwrap();
        assert!(seq > before);
        assert!(f.store.verify().unwrap().ok);
        assert!(f.store.rebuild().unwrap().replay.ok);
        assert!(f
            .store
            .agent_changes(before, None)
            .unwrap()
            .entries
            .is_empty());
        for op in [
            "member.key",
            "member.removed",
            "member.admitted",
            "member.set_box",
            "project.visible",
        ] {
            f.store
                .apply_entry(op, "{}", "test", None, |_| Ok(()))
                .unwrap();
        }
        let page = f.store.journal_tail(before, 50).unwrap();
        assert_eq!(
            page.entries
                .into_iter()
                .map(|row| row.op)
                .collect::<Vec<_>>(),
            ["project.visible"]
        );
    }

    #[test]
    fn s3_member_author_mismatch_rolls_back_and_signer_is_not_author() {
        let f = Fixture::new("member-author");
        enable(&f);
        let wrong = envelope(
            1,
            &json!({"op":"member.set_name","author":"02".repeat(16),"display_name":"Forged"}),
            false,
        );
        assert!(f
            .store
            .apply_remote_entry(&wrong, None)
            .unwrap_err()
            .to_string()
            .contains("author differs"));
        assert_eq!(
            f.store.identity_log_status().unwrap().last_applied_position,
            0
        );
        assert_eq!(
            f.store
                .read(
                    |c| c.query_row("SELECT COUNT(*) FROM member_name", [], |r| r
                        .get::<_, i64>(0))
                )
                .unwrap(),
            0
        );
        let good = envelope(
            1,
            &json!({"op":"member.set_name","author":"01".repeat(16),"display_name":"Studio"}),
            false,
        );
        assert_ne!(good.signer, good.author);
        f.store.apply_remote_entry(&good, None).unwrap();
        assert_eq!(
            f.store
                .read(
                    |c| c.query_row("SELECT display_name FROM member_name", [], |r| r
                        .get::<_, String>(0))
                )
                .unwrap(),
            "Studio"
        );
        assert_eq!(f.store.persisted_self_author().unwrap(), None);
        assert!(f.store.verify().unwrap().replay.ok);
    }

    #[test]
    fn s3_project_shared_cannot_bypass_member_author_validation() {
        let f = Fixture::new("member-project-forgery");
        enable(&f);
        let entry = envelope(
            1,
            &json!({"op":"project.shared","tables":{},"member_name":{"author":"01".repeat(16),"display_name":"Studio"}}),
            false,
        );
        assert!(f.store.apply_remote_entry(&entry, None).is_err());
        assert_eq!(
            f.store.identity_log_status().unwrap().last_applied_position,
            0
        );
    }

    #[test]
    fn s3_reader_supersede_keeps_member_name() {
        let f = Fixture::new("member-retention");
        enable(&f);
        f.store.apply_remote_entry(&envelope(1, &json!({"op":"member.set_name","author":"01".repeat(16),"display_name":"Studio"}), false), None).unwrap();
        let snapshot = |name: Option<Value>| {
            let mut v = json!({"snapshot_id":"s","part":1,"parts":1,"supersedes_through":1,"op":"shared.snapshot","tables":{}});
            if let Some(name) = name {
                v["member_name"] = name;
            }
            envelope(2, &v, true)
        };
        let before = f.store.generation().unwrap();
        let error = f
            .store
            .apply_remote_snapshot(&[snapshot(None)], None)
            .unwrap_err();
        assert!(error.to_string().contains("drops member name"), "{error}");
        assert_eq!(f.store.generation().unwrap(), before);
        assert_eq!(
            f.store.identity_log_status().unwrap().last_applied_position,
            1
        );
        f.store
            .apply_remote_snapshot(
                &[snapshot(Some(
                    json!({"author":"01".repeat(16),"display_name":"Studio"}),
                ))],
                None,
            )
            .unwrap();
        assert!(f.store.verify().unwrap().replay.ok);
    }

    #[test]
    fn s3_snapshot_names_only_its_author_and_only_in_part_one() {
        let f = Fixture::new("member-snapshot-guard");
        let name = json!({"author":"02".repeat(16),"display_name":"Other"});
        let snapshot = |part, name: Value| {
            let mut value =
                json!({"snapshot_id":"s","part":part,"parts":2,"op":"shared.snapshot","tables":{}});
            if !name.is_null() {
                value["member_name"] = name;
            }
            envelope(part, &value, true)
        };
        let raw = [b"part one".to_vec(), b"part two".to_vec()];
        assert!(snapshot_part_info(&snapshot(1, name.clone())).is_err());
        assert!(f
            .store
            .apply_hub_remote_snapshot(
                &[snapshot(1, name), snapshot(2, Value::Null)],
                &[0, 0],
                &raw
            )
            .is_err());
        let name = json!({"author":"01".repeat(16),"display_name":"Studio"});
        assert!(snapshot_part_info(&snapshot(2, name.clone())).is_err());
        assert!(f
            .store
            .apply_hub_remote_snapshot(
                &[snapshot(1, Value::Null), snapshot(2, name.clone())],
                &[0, 0],
                &raw,
            )
            .is_err());
        assert_eq!(
            f.store.identity_log_status().unwrap().last_applied_position,
            0
        );
        f.store
            .apply_hub_remote_snapshot(
                &[snapshot(1, name), snapshot(2, Value::Null)],
                &[0, 0],
                &raw,
            )
            .unwrap();
        assert_eq!(
            f.store.identity_log_status().unwrap().last_applied_position,
            2
        );
        assert!(f.store.verify().unwrap().replay.ok);
    }

    fn register(f: &Fixture, id: &str, roots: Vec<String>, workspace: Option<&str>) {
        f.store
            .register(RegisterRequest {
                project_id: Some(id.into()),
                name: id.into(),
                roots,
                workspace_id: workspace.map(str::to_string),
                ..Default::default()
            })
            .unwrap();
    }

    fn state(f: &Fixture) -> SharedState {
        f.store.read(SharedState::capture).unwrap()
    }

    fn envelope(position: i64, value: &impl serde::Serialize, snapshot: bool) -> RemoteEntry {
        RemoteEntry {
            position,
            entry_id: format!("fake-{position}"),
            author: "01".repeat(16),
            signer: "fake-source".into(),
            key_id: "key".into(),
            envelope_version: ENVELOPE_VERSION,
            kind: if snapshot { "snapshot" } else { "change" }.into(),
            entry: canonical_bytes(value),
        }
    }

    #[test]
    fn project_id_namespace_replay_keeps_a_recorded_id() {
        let f = Fixture::new("replay-id-prefix");
        enable(&f);
        let id = "agent:historical";
        let entry = envelope(
            1,
            &json!({"op":"project.shared","tables":{"project":{"upsert":[{
                "project_id":id,"name":"Historical","implicit":0,"seed_identity":null,
                "created_at":10,"updated_at":10,"domain":null
            }],"delete":[]}}}),
            false,
        );
        // New writes reserve other prefixes, but refusing an already-recorded
        // ID here would stop the shared log tail or prevent a journal rebuild.
        f.store.apply_remote_entry(&entry, None).unwrap();
        assert_eq!(f.store.resolve_project_id(id).unwrap().via, "current");
        f.store.rebuild().unwrap();
        assert_eq!(f.store.resolve_project_id(id).unwrap().via, "current");
    }

    fn empty_project() -> ProjectEntry {
        ProjectEntry {
            op: "project.shared".into(),
            tables: BTreeMap::new(),
            agents: vec![],
            member_name: None,
            member_box: None,
            requesting_agent_id: None,
            authorization: None,
        }
    }

    fn delta(f: &Fixture, before: SharedState) -> ProjectEntry {
        f.store
            .read(|conn| before.project_delta(&SharedState::capture(conn)?, conn))
            .unwrap()
    }

    fn append_local(f: &Fixture, op: &str, payload: Value) {
        f.store
            .apply_entry(op, &payload.to_string(), "test", None, |tx| {
                let seq = tx.last_insert_rowid();
                if op.starts_with("root_key.") {
                    crate::shared_entry::replay_root_keys(tx, payload.clone())?;
                } else if !crate::binding::replay_binding_op(tx, seq, op, &payload)?
                    && !crate::binding::replay_root_op(tx, seq, op, &payload, 0)?
                {
                    crate::ownership::replay_ownership_op(tx, op, &payload)?;
                }
                Ok(())
            })
            .unwrap();
    }

    fn local_checkout(f: &Fixture) -> (String, String) {
        let root = f.dir("checkout");
        let parent = f.dir("parent");
        register(f, "pj-P", vec![root.clone()], Some("W"));
        crate::mutations::tests::seed_project_without_local_checkout(
            &f.store, "pj-S", "pj-S", None,
        );
        append_local(
            f,
            "bind_root",
            json!({"canonicalRoot":root,"projectId":"pj-P","incarnation":"inc","registrationEpoch":"epoch"}),
        );
        append_local(
            f,
            "approve_root",
            json!({"canonicalRoot":root,"registrationEpoch":"epoch"}),
        );
        append_local(
            f,
            "attach_derived_parent",
            json!({"projectId":"pj-P","root":root,"incarnation":"inc","registrationEpoch":"epoch","container":parent}),
        );
        append_local(f, "set_owned_remotes", json!({"root":root,"remotes":[]}));
        let mut image = empty_project();
        image.tables.insert("project_root_key".into(), TableChanges { upsert:vec![serde_json::from_value(json!({"project_id":"pj-P","kind":"remote","root_key":"owner/repo","created_at":10})).unwrap()], delete:vec![] });
        f.store
            .apply_remote_entry(&envelope(1, &image, false), None)
            .unwrap();
        append_local(
            f,
            "root_key.backfill",
            json!({"mappings":[{"canonical_root":root,"kind":"remote","root_key":"owner/repo"}]}),
        );
        append_local(
            f,
            "root_key.assign",
            json!({"mappings":[{"canonical_root":root,"kind":"remote","root_key":"owner/repo"}]}),
        );
        (root, parent)
    }

    fn removal(f: &Fixture, successor: bool) -> ProjectEntry {
        let source = Fixture::new("cascade-source");
        // Install exactly this machine's shared rows, without any paths or epochs.
        source
            .store
            .apply_remote_entry(&envelope(1, &state(f).snapshot(vec![]), true), None)
            .unwrap();
        let before = state(&source);
        source
            .store
            .remove(RemoveRequest {
                project_id: Some("pj-P".into()),
                successor_project_id: successor.then(|| "pj-S".into()),
                ..Default::default()
            })
            .unwrap();
        delta(&source, before)
    }

    fn check_rebuild(f: &Fixture) {
        let verified = f.store.verify().unwrap();
        assert!(verified.ok, "{verified:?}");
        let before = image(f);
        let rebuilt = f.store.rebuild().unwrap();
        assert!(rebuilt.replay.ok, "{rebuilt:?}");
        assert_eq!(before, image(f));
    }

    /// `check_rebuild` for a journal holding a catalog removal. Replaying one
    /// advances the machine-local install marker, which is not rebuilt from the
    /// journal, so only the journal-derived tables must stay equal.
    fn check_rebuild_derived(f: &Fixture) {
        let derived = || {
            let mut tables = image(f);
            tables.retain(|name, _| crate::derived_tables::DERIVED_TABLES.contains(&name.as_str()));
            assert_eq!(tables.len(), crate::derived_tables::DERIVED_TABLES.len());
            tables
        };
        let verified = f.store.verify().unwrap();
        assert!(verified.ok, "{verified:?}");
        let before = derived();
        let rebuilt = f.store.rebuild().unwrap();
        assert!(rebuilt.replay.ok, "{rebuilt:?}");
        assert_eq!(before, derived());
    }

    fn column(f: &Fixture, sql: &str) -> Vec<String> {
        f.store
            .read(|conn| conn.prepare(sql)?.query_map([], |r| r.get(0))?.collect())
            .unwrap()
    }

    #[test]
    fn received_auto_updates_switch_verifies_and_rebuilds() {
        let f = Fixture::new("remote-auto-updates-switch");
        enable(&f);
        for (position, on) in [(1, true), (2, false), (3, true)] {
            let body = json!({"op":"catalog.auto_updates_set","on":on,"changed_at_ms":100 + position,
                "changed_on":"01".repeat(16),"log_position":position});
            f.store
                .apply_remote_entry(&envelope(position, &body, false), None)
                .unwrap();
            check_rebuild(&f);
            let setting = f.store.catalog_auto_updates().unwrap();
            assert_eq!((setting.on, setting.log_position), (on, position));
        }
    }

    #[test]
    fn received_auto_update_failure_verifies_and_rebuilds() {
        let f = Fixture::new("remote-auto-update-tried");
        enable(&f);
        let body = json!({"op":"catalog.auto_update_tried","records":[
            {"package":"@x/plugin","version":"1.0.1","reason":"activation_failed",
             "computer":"01".repeat(16),"at_ms":100}]});
        f.store
            .apply_remote_entry(&envelope(1, &body, false), None)
            .unwrap();
        check_rebuild(&f);
        assert_eq!(
            column(
                &f,
                "SELECT package||' '||version||' '||reason FROM catalog_auto_update_tried"
            ),
            ["@x/plugin 1.0.1 activation_failed"]
        );
    }

    #[test]
    fn received_catalog_removal_verifies_and_rebuilds() {
        use crate::catalog_install_target::tests::{pin, selection};
        use crate::catalog_use::{Changes, Detach, Row, RowKey, User, UserKind};
        let f = Fixture::new("remote-catalog-remove");
        enable(&f);
        register(&f, "pj-P", vec![], None);
        let mut profile = pin("@x/profile");
        profile.kind = entorhinal_catalog::Kind::MemoryProfile;
        profile.role = Some(entorhinal_catalog::record::MemoryRole::Project);
        let mut before = selection(vec![pin("@x/plugin"), profile.clone()]);
        before.incarnations = before
            .closure
            .iter()
            .map(|pin| (pin.name.clone(), "install-1".into()))
            .collect();
        let install = json!({"op":crate::catalog_install_target::SET_OP,"selection":before});
        f.store
            .apply_remote_entry(&envelope(1, &install, false), None)
            .unwrap();
        check_rebuild(&f);

        let mut after = selection(vec![profile]);
        after
            .incarnations
            .insert("@x/profile".into(), "install-1".into());
        let uses = Changes {
            delete: vec![],
            write: vec![Row {
                key: RowKey {
                    package: "@x/profile".into(),
                    user: User {
                        kind: UserKind::Project,
                        id: "pj-P".into(),
                    },
                    owner: "entorhinal".into(),
                },
                incarnation: "install-1".into(),
                detach: Detach::Auto,
            }],
        };
        let remove = json!({"op":crate::catalog_remove::OP,
            "request":{"package":"@x/plugin","plan_digest":"ab".repeat(32)},
            "selection":after,
            "resets":[{"project":"pj-P","package":"@x/profile","version":"1.0.0"}],
            "uses":uses,"set_at_ms":200,
            "automatic_tried":[{"package":"@x/plugin","version":"1.0.0","reason":"removed",
                "computer":"01".repeat(16),"at_ms":200}]});
        f.store
            .apply_remote_entry(&envelope(2, &remove, false), None)
            .unwrap();
        check_rebuild_derived(&f);
        for (sql, expected) in [
            ("SELECT name FROM catalog_install_pin", "@x/profile"),
            ("SELECT name FROM catalog_install_lock", "@x/profile"),
            ("SELECT name FROM project_pack", "@x/profile"),
            ("SELECT user_id FROM catalog_use", "pj-P"),
            ("SELECT reason FROM catalog_auto_update_tried", "removed"),
        ] {
            assert_eq!(column(&f, sql), [expected], "{sql}");
        }
    }

    #[test]
    fn received_member_box_verifies_and_rebuilds() {
        let f = Fixture::new("remote-member-box");
        enable(&f);
        let author = "01".repeat(16);
        let body = json!({"op":"member.set_box","author":author,"box_id":"ab".repeat(16)});
        f.store
            .apply_remote_entry(&envelope(1, &body, false), None)
            .unwrap();
        check_rebuild(&f);
        assert_eq!(f.store.member_box(&author).unwrap(), Some("ab".repeat(16)));
    }

    #[test]
    fn local_automatic_update_history_and_removal_verify_and_rebuild() {
        use crate::catalog_auto_updates::{AutomaticInstall, FailedActivation, SetRequest};
        use crate::catalog_install_target::{
            tests::{pin, replace, selection},
            InstallEditCheck, InstallPinRequest, InstallSelection,
        };
        use crate::catalog_remove::{Checked, Plan, Request};
        use crate::catalog_use::Membership;
        let f = Fixture::new("local-automatic-updates");
        let computer = "01".repeat(16);
        let writer = f.store.with_principal("test");
        let set = SetRequest {
            on: true,
            expect_log_position: 0,
            expect_fleet: None,
            request_key: "switch".into(),
        };
        writer
            .set_catalog_auto_updates(&set, &computer, 100)
            .unwrap();
        check_rebuild(&f);

        replace(&f.store, selection(vec![pin("@x/plugin")]), "install");
        let mut newer = pin("@x/plugin");
        newer.version = "1.0.1".into();
        let next = selection(vec![newer]);
        let before = f.store.catalog_install_selection().unwrap();
        let setting = f.store.catalog_auto_updates().unwrap();
        writer
            .catalog_set_install_pins_automatic(
                InstallPinRequest {
                    request_key: "automatic".into(),
                    request_digest: "fixture".into(),
                    base_pin_digest: before.digest().unwrap(),
                    base_incarnation_digest: before.incarnation_digest(),
                    confirmation_stamp: f
                        .store
                        .catalog_install_confirmation_stamp(&next.closure)
                        .unwrap(),
                    selection: next,
                },
                InstallEditCheck {
                    edit: None,
                    membership: Membership::Local(None),
                    used_by_digest: None,
                },
                None,
                200,
                &AutomaticInstall {
                    switch_position: setting.log_position,
                    switch_fleet: setting.fleet,
                    package: "@x/plugin".into(),
                    version: "1.0.1".into(),
                    review_digest: "ab".repeat(32),
                    computer: computer.clone(),
                    first_party: ["@x/plugin".to_owned()].into(),
                },
            )
            .unwrap();
        check_rebuild(&f);

        let installed = f.store.catalog_install_selection().unwrap();
        writer
            .catalog_record_automatic_activation_failure(
                &FailedActivation {
                    pin_digest: installed.digest().unwrap(),
                    incarnation_digest: installed.incarnation_digest(),
                    packages: Default::default(),
                    computer,
                },
                300,
            )
            .unwrap();
        let reason = "SELECT reason FROM catalog_auto_update_tried WHERE version='1.0.1'";
        assert_eq!(column(&f, reason), ["activation_failed"]);
        check_rebuild(&f);

        let empty = InstallSelection::default();
        let inputs = f
            .store
            .catalog_remove_inputs(&empty, Membership::Local(None))
            .unwrap();
        let plan = Plan::new("@x/plugin", &inputs, &empty, vec![]);
        writer
            .catalog_remove_from_all(
                Checked {
                    request: Request {
                        package: "@x/plugin".into(),
                        plan_digest: plan.plan_digest.clone(),
                    },
                    key: "remove",
                    request_digest: "fixture",
                    inputs,
                    plan,
                    selection: empty,
                    membership: Membership::Local(None),
                },
                400,
            )
            .unwrap();
        assert!(f.store.catalog_install_selection().unwrap().pins.is_empty());
        assert_eq!(column(&f, reason), ["removed"]);
        check_rebuild_derived(&f);
    }

    #[test]
    fn supersede_replaces_shared_rows_cascades_local_rows_and_replays_cleared_keys() {
        let source = Fixture::new("supersede-cascade-source");
        for (project, workspace) in [("pj-P1", "W1"), ("pj-P2", "W2")] {
            crate::mutations::tests::seed_project_without_local_checkout(
                &source.store,
                project,
                project,
                Some(workspace),
            );
        }
        let mut first = serde_json::to_value(state(&source).snapshot(vec![])).unwrap();
        first["tables"]["project_root_key"]["upsert"] = json!([
            {"project_id":"pj-P1","kind":"label","root_key":"K","created_at":1},
            {"project_id":"pj-P1","kind":"remote","root_key":"owner/old","created_at":1},
            {"project_id":"pj-P2","kind":"label","root_key":"pj-local","created_at":1}
        ]);
        first["snapshot_id"] = "original".into();
        first["part"] = 1.into();
        first["parts"] = 1.into();
        let f = Fixture::new("supersede-cascade-member");
        enable(&f);
        f.store
            .apply_remote_snapshot(&[envelope(1, &first, true)], None)
            .unwrap();
        let root = f.dir("label-root");
        let remote = f.dir("remote-root");
        let removed = f.dir("removed-root");
        let workspace_root = f.dir("workspace-root");
        let git = |args: &[&str]| {
            let output = std::process::Command::new("git")
                .arg("-C")
                .arg(&remote)
                .args(args)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        };
        git(&["init", "-q"]);
        assert!(std::process::Command::new("git")
            .arg("-C")
            .arg(&removed)
            .args(["init", "-q"])
            .status()
            .unwrap()
            .success());
        git(&[
            "remote",
            "add",
            "origin",
            "https://github.com/owner/old.git",
        ]);
        let label_request = AttachRootRequest {
            path: root.clone(),
            project_id: Some("pj-P1".into()),
            label: Some("K".into()),
            ..Default::default()
        };
        let remote_request = AttachRootRequest {
            path: remote.clone(),
            ..Default::default()
        };
        f.store.attach_root(label_request.clone()).unwrap();
        f.store.attach_root(remote_request.clone()).unwrap();
        f.store
            .attach_root(AttachRootRequest {
                path: removed.clone(),
                project_id: Some("pj-P2".into()),
                label: Some("pj-local".into()),
                ..Default::default()
            })
            .unwrap();
        let epoch: String = f
            .store
            .read(|conn| {
                conn.query_row(
                    "SELECT registration_epoch FROM root_binding WHERE canonical_root=?1",
                    [&removed],
                    |r| r.get(0),
                )
            })
            .unwrap();
        append_local(
            &f,
            "approve_root",
            json!({"canonicalRoot":removed,"registrationEpoch":epoch}),
        );
        f.store
            .set_workspace_root(SetWorkspaceRootRequest {
                workspace_id: "W2".into(),
                root: Some(workspace_root),
                ..Default::default()
            })
            .unwrap();
        check_rebuild(&f);

        let replacement = Fixture::new("supersede-cascade-replacement");
        crate::mutations::tests::seed_project_without_local_checkout(
            &replacement.store,
            "pj-P1",
            "pj-P1",
            Some("W1"),
        );
        let mut last = serde_json::to_value(state(&replacement).snapshot(vec![])).unwrap();
        last["tables"]["project_root_key"]["upsert"] = json!([
            {"project_id":"pj-P1","kind":"remote","root_key":"owner/new","created_at":2}
        ]);
        last["snapshot_id"] = "replacement".into();
        last["part"] = 1.into();
        last["parts"] = 1.into();
        last["supersedes_through"] = 1.into();
        f.store
            .apply_remote_snapshot(&[envelope(2, &last, true)], None)
            .unwrap();
        f.store.read(|conn| {
            let roots = conn.prepare("SELECT canonical_root,project_id,root_key_kind,root_key FROM project_root ORDER BY canonical_root")?.query_map([], |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,Option<String>>(2)?,r.get::<_,Option<String>>(3)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(roots.len(), 2);
            assert!(roots.iter().all(|(path, project, kind, key)| [root.as_str(),remote.as_str()].contains(&path.as_str()) && project == "pj-P1" && kind.is_none() && key.is_none()));
            for table in ["project", "project_root", "root_binding", "project_alias", "derived_root_parent", "project_root_key", "project_workspace"] {
                assert_eq!(conn.query_row(&format!("SELECT COUNT(*) FROM {table} WHERE project_id='pj-P2'"), [], |r| r.get::<_,i64>(0))?, 0, "{table}");
            }
            for table in ["workspace_root", "workspace_member", "workspace"] {
                assert_eq!(conn.query_row(&format!("SELECT COUNT(*) FROM {table} WHERE workspace_id='W2'"), [], |r| r.get::<_,i64>(0))?, 0, "{table}");
            }
            assert_eq!(conn.query_row("SELECT COUNT(*) FROM root_approval WHERE registration_epoch=?1", [&epoch], |r| r.get::<_,i64>(0))?, 0);
            let bytes: Vec<u8> = conn.query_row("SELECT entry FROM registry_journal WHERE log_position=2", [], |r| r.get(0))?;
            let entry: ProjectEntry = serde_json::from_slice(&bytes).map_err(decode_error)?;
            assert_eq!(entry.tables["project"].delete, vec![serde_json::from_value(json!({"project_id":"pj-P2"})).unwrap()]);
            assert_eq!(entry.tables["project_root_key"].delete.len(), 3);
            let payload: String = conn.query_row("SELECT payload_json FROM registry_journal WHERE log_position=2", [], |r| r.get(0))?;
            let payload: Value = serde_json::from_str(&payload).map_err(decode_error)?;
            assert_eq!(payload["snapshot_part"], last);
            assert!(payload["snapshot_part"]["tables"]["project_root_key"]["delete"].as_array().unwrap().is_empty());
            Ok(())
        }).unwrap();
        for (kind, key) in [("label", "K"), ("remote", "owner/old")] {
            assert!(f
                .store
                .resolve_root_key(ResolveRootKeyRequest {
                    project_id: "pj-P1".into(),
                    kind: kind.into(),
                    root_key: key.into()
                })
                .unwrap()
                .roots
                .is_empty());
        }
        check_rebuild(&f);
        assert!(f
            .store
            .attach_root(label_request.clone())
            .unwrap_err()
            .to_string()
            .starts_with("root_key_not_found:"));
        f.store
            .remove_root(RemoveRootRequest {
                project_id: "pj-P1".into(),
                root: root.clone(),
                ..Default::default()
            })
            .unwrap();
        assert!(f
            .store
            .attach_root(label_request)
            .unwrap_err()
            .to_string()
            .starts_with("root_key_not_found:"));
        git(&[
            "remote",
            "set-url",
            "origin",
            "https://github.com/owner/new.git",
        ]);
        assert!(f
            .store
            .attach_root(remote_request.clone())
            .unwrap_err()
            .to_string()
            .starts_with("root_conflict:"));
        f.store
            .remove_root(RemoveRootRequest {
                project_id: "pj-P1".into(),
                root: remote.clone(),
                ..Default::default()
            })
            .unwrap();
        f.store.attach_root(remote_request).unwrap();
        assert_eq!(
            f.store
                .resolve_root_key(ResolveRootKeyRequest {
                    project_id: "pj-P1".into(),
                    kind: "remote".into(),
                    root_key: "owner/new".into()
                })
                .unwrap()
                .roots,
            vec![remote]
        );
        check_rebuild(&f);
    }

    #[test]
    fn received_changes_refuse_occupied_and_older_positions_without_writes() {
        let f = Fixture::new("remote-old-position");
        enable(&f);
        f.store
            .apply_remote_entry(&envelope(1, &empty_project(), false), None)
            .unwrap();
        f.store
            .apply_remote_entry(&envelope(2, &empty_project(), false), None)
            .unwrap();
        let before = image(&f);
        // A delayed or duplicated read must not rewind progress, even when its
        // entry id is new locally and therefore cannot hit a uniqueness constraint.
        for position in [2, 1, 0] {
            let mut entry = envelope(position, &empty_project(), false);
            entry.entry_id = format!("late-{position}");
            let error = f.store.apply_remote_entry(&entry, None).unwrap_err();
            assert!(error
                .to_string()
                .contains("entry is not the next log position"));
            assert_eq!(image(&f), before);
        }
        f.store
            .apply_remote_entry(&envelope(3, &empty_project(), false), None)
            .unwrap();
        assert_eq!(
            f.store.identity_log_status().unwrap().last_applied_position,
            3
        );
    }

    #[test]
    fn snapshot_installer_refuses_a_valid_but_incomplete_prefix_atomically() {
        let f = Fixture::new("remote-snapshot-prefix");
        enable(&f);
        let entries = (1..=2)
            .map(|part| {
                envelope(
                    part,
                    &json!({
                        "snapshot_id":"two-part-snapshot", "part":part, "parts":2,
                        "op":"shared.snapshot", "tables":{}
                    }),
                    true,
                )
            })
            .collect::<Vec<_>>();
        let before = image(&f);
        // Each part is individually valid. Completeness must be checked by the
        // installer itself, not only by the network reader that normally calls it.
        let error = f
            .store
            .apply_remote_snapshot(&entries[..1], None)
            .unwrap_err();
        assert!(error
            .to_string()
            .contains("snapshot parts are not complete and ordered"));
        assert_eq!(image(&f), before);
        f.store.apply_remote_snapshot(&entries, None).unwrap();
        assert_eq!(
            f.store.identity_log_status().unwrap().last_applied_position,
            2
        );
    }

    #[test]
    fn hub_tail_advances_without_settling_historical_pending_entries() {
        let f = Fixture::new("hub-legacy-pending");
        enable(&f);
        f.store
            .apply_entry("test-pending", "{}", "test", None, |tx| {
                tx.execute("UPDATE identity_log_state SET hub_log_base=0", [])?;
                tx.execute(
                    "INSERT INTO pending_entry(entry_id,expected_head) VALUES('historical',0)",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        for position in [1, 2] {
            f.store
                .apply_hub_remote_entry(&envelope(position, &empty_project(), false), 0, b"fixture")
                .unwrap();
            let status = f.store.identity_log_status().unwrap();
            assert_eq!(status.last_applied_position, position);
            assert_eq!(status.last_seen_head, position);
            assert_eq!(status.pending_write_count, 1);
        }
    }

    #[test]
    fn own_agent_receipt_advances_without_replaying_or_appending_to_the_feed() {
        let f = Fixture::new("remote-own-agent");
        enable(&f);
        f.store
            .apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
            .unwrap();
        let params = json!({
            "request_key":"own-create", "name":"Own Agent", "tag":"tag", "role":"assistant"
        });
        f.store.agent_mutation("agent.create", params, 50).unwrap();
        // Model a receipt committed by the old writer before this database
        // was reopened. The retired writer is not needed to apply it again.
        f.store.db.with_conn_fenced(|tx| {
            tx.execute("UPDATE registry_journal SET entry_id='own-agent-entry',log_position=1 WHERE op='agent.create'", [])?;
            Ok(())
        }).unwrap();
        let (seq, bytes) = f.store.read(|conn| conn.query_row(
            "SELECT seq,entry FROM registry_journal WHERE entry_id='own-agent-entry' AND origin='here'", [],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, Vec<u8>>(1)?))
        )).unwrap();
        // Simulate reading the durable receipt again. Agent replay can look
        // idempotent in the projection while silently duplicating the identity feed.
        f.store
            .apply_entry("test-rewind", "{}", "test", None, |tx| {
                tx.execute("UPDATE identity_log_state SET last_applied_position=0", [])?;
                Ok(())
            })
            .unwrap();
        let before = f.store.agent_snapshot().unwrap();
        let generation = f.store.generation().unwrap();
        let mut entry = envelope(1, &empty_project(), false);
        entry.entry_id = "own-agent-entry".into();
        entry.entry = bytes;
        assert_eq!(
            f.store
                .apply_remote_entry(&entry, Some(&entry.author))
                .unwrap(),
            seq
        );
        assert_eq!(f.store.persisted_self_author().unwrap(), Some(entry.author));
        assert_eq!(f.store.generation().unwrap(), generation);
        assert_eq!(
            serde_json::to_value(f.store.agent_snapshot().unwrap()).unwrap(),
            serde_json::to_value(before).unwrap()
        );
        assert_eq!(
            f.store.identity_log_status().unwrap().last_applied_position,
            1
        );
    }

    #[test]
    fn remote_delete_cannot_erase_a_machine_local_implicit_alias() {
        let f = Fixture::new("remote-delete-implicit-alias");
        let root = f.dir("checkout");
        register(&f, "pj-Local", vec![root.clone()], None);
        enable(&f);
        let source = Fixture::new("remote-delete-alias-source");
        let start = state(&source);
        register(&source, "pj-Remote", vec![], None);
        let mut change = delta(&source, start);
        // Delete rows contain only primary keys. They must obey the same path
        // isolation rule as upserts, or a peer can destroy local checkout aliases.
        change.tables.insert(
            "project_alias".into(),
            TableChanges {
                upsert: vec![],
                delete: vec![
                    serde_json::from_value(json!({"old_id": implicit_project_id(&root)})).unwrap(),
                ],
            },
        );
        let before = image(&f);
        let error = f
            .store
            .apply_remote_entry(&envelope(1, &change, false), None)
            .unwrap_err();
        assert!(error
            .to_string()
            .contains("implicit aliases are machine-local"));
        assert_eq!(image(&f), before);
        change.tables.remove("project_alias");
        f.store
            .apply_remote_entry(&envelope(1, &change, false), None)
            .unwrap();
        assert_eq!(f.store.enumerate(None).unwrap().projects.len(), 2);
    }

    fn image(f: &Fixture) -> BTreeMap<String, Vec<Vec<rusqlite::types::Value>>> {
        f.store.read(|conn| {
            let names = conn.prepare("SELECT name FROM sqlite_schema WHERE type='table' AND name <> 'cortexkit_fence' ORDER BY name")?.query_map([],|r| r.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            names.into_iter().map(|name| {
                let mut stmt = conn.prepare(&format!("SELECT * FROM {name}"))?;
                let count = stmt.column_count();
                let mut rows = stmt.query_map([],|r| (0..count).map(|i| r.get(i)).collect::<rusqlite::Result<Vec<rusqlite::types::Value>>>())?.collect::<rusqlite::Result<Vec<_>>>()?;
                rows.sort_by_key(|row| format!("{row:?}"));
                Ok((name,rows))
            }).collect()
        }).unwrap()
    }

    #[test]
    fn remote_project_delete_retires_authority_and_deletes_local_dependents() {
        let f = Fixture::new("remote-delete");
        let (root, _) = local_checkout(&f);
        f.store
            .apply_remote_entry(&envelope(2, &removal(&f, false), false), None)
            .unwrap();
        f.store
            .read(|conn| {
                for table in [
                    "project_root",
                    "derived_root_parent",
                    "root_binding",
                    "root_approval",
                    "root_owned_remotes",
                    "project_root_key",
                    "project_alias",
                    "project_workspace",
                    "workspace_member",
                ] {
                    let n: i64 =
                        conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))?;
                    assert_eq!(n, 0, "{table} survived deletion");
                }
                let row: (String, String, String) = conn.query_row(
                    "SELECT canonical_root,project_id,reason FROM retired_binding",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )?;
                assert_eq!(row, (root, "pj-P".into(), "removed".into()));
                Ok(())
            })
            .unwrap();
        check_rebuild(&f);
    }

    #[test]
    fn remote_successor_moves_local_rows_without_binding_or_approval() {
        let f = Fixture::new("remote-successor");
        let (root, parent) = local_checkout(&f);
        f.store
            .apply_remote_entry(&envelope(2, &removal(&f, true), false), None)
            .unwrap();
        f.store
            .read(|conn| {
                for table in [
                    "project_root",
                    "derived_root_parent",
                    "project_root_key",
                    "project_alias",
                ] {
                    let wrong: i64 = conn.query_row(
                        &format!("SELECT COUNT(*) FROM {table} WHERE project_id <> 'pj-S'"),
                        [],
                        |r| r.get(0),
                    )?;
                    assert_eq!(wrong, 0, "{table} was not moved");
                    let n: i64 =
                        conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))?;
                    assert!(n > 0, "{table} was deleted instead of moved");
                }
                assert_eq!(
                    conn.query_row(
                        "SELECT root_key FROM project_root WHERE canonical_root=?1",
                        [&root],
                        |r| r.get::<_, String>(0)
                    )?,
                    "owner/repo"
                );
                assert_eq!(
                    conn.query_row(
                        "SELECT canonical_parent FROM derived_root_parent",
                        [],
                        |r| r.get::<_, String>(0)
                    )?,
                    parent
                );
                for table in ["root_binding", "root_approval"] {
                    assert_eq!(
                        conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r
                            .get::<_, i64>(0))?,
                        0
                    );
                }
                assert_eq!(
                    conn.query_row("SELECT reason FROM retired_binding", [], |r| r
                        .get::<_, String>(0))?,
                    "removed"
                );
                assert_eq!(
                    conn.query_row("SELECT COUNT(*) FROM root_owned_remotes", [], |r| r
                        .get::<_, i64>(0))?,
                    1
                );
                Ok(())
            })
            .unwrap();
        check_rebuild(&f);
    }

    #[test]
    fn remote_workspace_delete_drops_local_path_and_all_members() {
        let f = Fixture::new("remote-workspace");
        register(&f, "pj-P", vec![], Some("W"));
        let root = f.dir("workspace");
        f.store
            .set_workspace_root(SetWorkspaceRootRequest {
                workspace_id: "W".into(),
                root: Some(root),
                ..Default::default()
            })
            .unwrap();
        f.store.db.with_conn_fenced(|tx| {
            tx.execute("INSERT INTO workspace_member VALUES('W','remote','legacy-device','remote-project')", [])?;
            Ok(())
        }).unwrap();
        let mut image = empty_project();
        image.tables.insert(
            "project_workspace".into(),
            TableChanges {
                upsert: vec![],
                delete: vec![serde_json::from_value(json!({"project_id":"pj-P"})).unwrap()],
            },
        );
        image.tables.insert(
            "workspace".into(),
            TableChanges {
                upsert: vec![],
                delete: vec![serde_json::from_value(json!({"workspace_id":"W"})).unwrap()],
            },
        );
        f.store
            .apply_remote_entry(&envelope(1, &image, false), None)
            .unwrap();
        register(&f, "pj-Q", vec![], Some("W"));
        f.store
            .read(|conn| {
                assert_eq!(
                    conn.query_row("SELECT COUNT(*) FROM workspace_root", [], |r| r
                        .get::<_, i64>(0))?,
                    0
                );
                assert_eq!(
                    conn.query_row("SELECT project_id FROM workspace_member", [], |r| r
                        .get::<_, String>(0))?,
                    "pj-Q"
                );
                Ok(())
            })
            .unwrap();
        check_rebuild(&f);
    }

    #[test]
    fn remote_apply_rejects_unknown_envelopes_and_constraints_atomically() {
        let f = Fixture::new("remote-invalid");
        register(&f, "pj-P", vec![], None);
        let before = image(&f);
        let mut cases = vec![];
        let valid = envelope(1, &empty_project(), false);
        cases.push(RemoteEntry {
            envelope_version: 99,
            ..envelope(1, &empty_project(), false)
        });
        cases.push(RemoteEntry {
            kind: "other".into(),
            ..envelope(1, &empty_project(), false)
        });
        cases.push(envelope(1, &json!({"op":"future.op","tables":{}}), false));
        cases.push(envelope(
            1,
            &json!({"op":"project.shared","tables":{"future_table":{"upsert":[],"delete":[]}}}),
            false,
        ));
        cases.push(envelope(1,&json!({"op":"project.shared","tables":{"workspace":{"upsert":[{"workspace_id":"W","name":"W","created_at":0,"updated_at":0,"root":"/foreign"}],"delete":[]}}}),false));
        cases.push(envelope(1,&json!({"op":"project.shared","tables":{"project_root_key":{"upsert":[{"project_id":"pj-P","kind":"unknown","root_key":"x","created_at":0}],"delete":[]}}}),false));
        cases.push(envelope(1,&json!({"op":"project.shared","tables":{"workspace":{"upsert":[{"workspace_id":"W","name":"W","created_at":0,"updated_at":0}],"delete":[]},"project_workspace":{"upsert":[{"project_id":"missing","workspace_id":"W"}],"delete":[]}}}),false));
        cases.push(envelope(1, &empty_project(), true));
        for entry in cases {
            let error = f.store.apply_remote_entry(&entry, None).unwrap_err();
            assert!(error.to_string().starts_with("apply_failed"), "{error}");
            assert_eq!(before, image(&f), "invalid entry applied partially");
        }
        f.store.apply_remote_entry(&valid, None).unwrap();
        assert_eq!(f.store.generation().unwrap(), 2);
        check_rebuild(&f);
    }

    /// Foreign keys are deferred while an entry's rows are installed. An entry
    /// that leaves a row pointing at a missing parent is still refused before
    /// commit with `apply_failed`, and keeps nothing.
    #[test]
    fn remote_entry_leaving_a_dangling_reference_is_refused() {
        let f = Fixture::new("remote-dangling");
        let before = image(&f);
        let entry = envelope(
            1,
            &json!({"op":"project.shared","tables":{"project_root_key":{"upsert":[{"project_id":"pj-missing","kind":"label","root_key":"dangling","created_at":0}],"delete":[]}}}),
            false,
        );
        let error = f.store.apply_remote_entry(&entry, None).unwrap_err();
        assert!(error.to_string().starts_with("apply_failed"), "{error}");
        assert!(
            error
                .to_string()
                .contains("shared after-image violates a foreign key"),
            "{error}"
        );
        assert_eq!(before, image(&f), "refused entry applied partially");
    }

    /// The foreign-key check covers what the entry's own writes left
    /// unresolved, not every row in the store: a dangling row committed
    /// earlier (here with enforcement off) neither costs a scan nor fences
    /// every later entry.
    #[test]
    fn remote_apply_checks_only_the_entrys_own_foreign_key_violations() {
        let f = Fixture::new("remote-old-dangling");
        let cortexkit_store::StorageBackend::Sqlite { path } = &f.store.descriptor.backend else {
            panic!("fixture stores are SQLite");
        };
        // A separate connection outside any transaction can turn enforcement off.
        let raw = rusqlite::Connection::open(path).unwrap();
        raw.execute_batch("PRAGMA foreign_keys=OFF").unwrap();
        raw.execute(
            "INSERT INTO project_root_key(project_id,kind,root_key,created_at) VALUES('pj-gone','label','old',0)",
            [],
        )
        .unwrap();
        let stale: bool = raw
            .prepare("PRAGMA foreign_key_check(project_root_key)")
            .unwrap()
            .exists([])
            .unwrap();
        assert!(stale, "the fixture row must dangle");
        drop(raw);
        f.store
            .apply_remote_entry(&envelope(1, &empty_project(), false), None)
            .unwrap();
    }

    /// Every applied entry and every inventory read look the journal up by
    /// entry ID, log position or the last store adoption. Without these
    /// partial indexes each lookup scans the whole journal.
    #[test]
    fn journal_lookups_use_the_partial_journal_indexes() {
        let f = Fixture::new("journal-lookup-plans");
        let plan = |sql: &str, param: &dyn rusqlite::ToSql| {
            f.store
                .read(|conn| {
                    let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
                    let rows = statement
                        .query_map([param], |r| r.get::<_, String>(3))?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    Ok(rows.join("\n"))
                })
                .unwrap()
        };
        for (sql, param, indexes) in [
            (
                OWN_ENTRY_SQL,
                &"entry" as &dyn rusqlite::ToSql,
                &["registry_journal_entry_id", "registry_journal_adopt"][..],
            ),
            (
                crate::hub_store::JOURNAL_LOG_POSITION_SQL,
                &"entry",
                &["registry_journal_entry_id"][..],
            ),
            (
                crate::hub_store::FLEET_IDENTITY_SQL,
                &0_i64,
                &["registry_journal_log_position"][..],
            ),
        ] {
            let plan = plan(sql, param);
            for index in indexes {
                assert!(
                    plan.contains(&format!("USING INDEX {index} "))
                        || plan.contains(&format!("USING COVERING INDEX {index} ")),
                    "{sql}\n{plan}"
                );
            }
            assert!(!plan.contains("SCAN registry_journal"), "{sql}\n{plan}");
        }
    }

    #[test]
    fn mixed_history_restores_here_entries_remote_projects_and_agent_ops() {
        let f = Fixture::new("mixed-history");
        register(&f, "pj-legacy", vec![f.dir("pj-legacy")], Some("W"));
        enable(&f);
        let local_root = f.dir("pj-local");
        register(&f, "pj-local", vec![local_root.clone()], None);
        // The recorded after-image, not the request, is authoritative for shared
        // cells. Keep the original request's path for machine-local replay.
        f.store
            .db
            .with_conn_fenced(|tx| {
                let bytes: Vec<u8> = tx.query_row(
                    "SELECT entry FROM registry_journal WHERE op='register' AND stream='shared'",
                    [],
                    |r| r.get(0),
                )?;
                let mut stored: ProjectEntry =
                    serde_json::from_slice(&bytes).map_err(decode_error)?;
                stored.tables.get_mut("project").unwrap().upsert[0]
                    .insert("name".into(), json!("after-image"));
                tx.execute(
                    "UPDATE project SET name='after-image' WHERE project_id='pj-local'",
                    [],
                )?;
                tx.execute(
                    "UPDATE registry_journal SET entry=?1 WHERE stream='shared'",
                    [canonical_bytes(&stored)],
                )?;
                Ok(())
            })
            .unwrap();
        let source = Fixture::new("mixed-source");
        register(
            &source,
            "pj-remote",
            vec![source.dir("foreign-checkout")],
            Some("RW"),
        );
        // Fake source's agent entries retain their operation names and local
        // feed cursors even when their source seqs differ.
        source
            .store
            .apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
            .unwrap();
        source
            .store
            .agent_mutation(
                "agent.create",
                json!({"request_key":"bootstrap","name":"bootstrap","tag":"tag","role":"assistant"}),
                50,
            )
            .unwrap();
        let agents = source.store.agent_snapshot().unwrap();
        let bootstrap =
            AgentChangeEntry::new("agent.import", agents.agents[0].clone(), agents.claims);
        let snapshot = state(&source).snapshot(vec![bootstrap]);
        f.store
            .apply_remote_entry(&envelope(1, &snapshot, true), None)
            .unwrap();
        let created: Value = serde_json::from_slice(
            &source
                .store
                .agent_mutation(
                    "agent.create",
                    json!({"request_key":"create","name":"one","tag":"tag","role":"assistant"}),
                    100,
                )
                .unwrap(),
        )
        .unwrap();
        let id = created["result"]["agent"]["agent_id"].as_str().unwrap();
        source
            .store
            .agent_mutation(
                "agent.rename",
                json!({"request_key":"rename","agent_id":id,"name":"two"}),
                200,
            )
            .unwrap();
        let entries:Vec<AgentChangeEntry> = source.store.read(|conn| conn.prepare("SELECT payload_json FROM registry_journal WHERE request_key IN ('create','rename') ORDER BY seq")?.query_map([],|r| {
            let payload:String = r.get(0)?;
            let payload:Value = serde_json::from_str(&payload).map_err(decode_error)?;
            serde_json::from_value(payload["entry"].clone()).map_err(decode_error)
        })?.collect()).unwrap();
        for (i, entry) in entries.iter().enumerate() {
            f.store
                .apply_remote_entry(&envelope(i as i64 + 2, entry, false), None)
                .unwrap();
        }
        let bootstrap_id = snapshot.agents[0].agent_id.clone();
        f.store
            .agent_mutation(
                "agent.rename",
                json!({"request_key":"here-rename","agent_id":bootstrap_id,"name":"local-agent"}),
                300,
            )
            .unwrap();
        f.store
            .db
            .with_conn_fenced(|tx| {
                let payload: String = tx.query_row(
                    "SELECT payload_json FROM registry_journal WHERE request_key='here-rename'",
                    [],
                    |r| r.get(0),
                )?;
                let mut payload: Value = serde_json::from_str(&payload).map_err(decode_error)?;
                payload["entry"]["row"]["name"] = json!("non-authoritative payload");
                tx.execute(
                    "UPDATE registry_journal SET payload_json=?1 WHERE request_key='here-rename'",
                    [payload.to_string()],
                )?;
                Ok(())
            })
            .unwrap();
        let changes = f.store.agent_changes(0, Some(100)).unwrap();
        assert_eq!(
            changes
                .entries
                .iter()
                .map(|entry| entry.op.as_str())
                .collect::<Vec<_>>(),
            vec![
                "agent.import",
                "agent.create",
                "agent.rename",
                "agent.rename"
            ]
        );
        assert!(changes.entries[0].seq < changes.entries[1].seq);
        assert_eq!(
            f.store
                .resolve(&local_root)
                .unwrap()
                .project_name
                .as_deref(),
            Some("after-image")
        );
        f.store
            .read(|conn| {
                assert_eq!(
                    conn.query_row("SELECT COUNT(*) FROM project_root", [], |r| r
                        .get::<_, i64>(0))?,
                    2
                );
                assert_eq!(
                    conn.query_row(
                        "SELECT project_id FROM workspace_member WHERE workspace_id='RW'",
                        [],
                        |r| r.get::<_, String>(0)
                    )?,
                    "pj-remote"
                );
                Ok(())
            })
            .unwrap();
        check_rebuild(&f);
    }

    #[test]
    fn remote_agent_claims_cannot_release_another_owner_or_leave_invalid_liveness() {
        let f = Fixture::new("remote-agent-claims");
        enable(&f);
        f.store
            .apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
            .unwrap();
        let a = "agent_0000000000000001";
        let b = "agent_0000000000000002";
        for (id, name) in [(a, "Ada"), (b, "Grace")] {
            f.store
                .with_principal("test")
                .agent_mutation_with_id(
                    "agent.create",
                    json!({"role":"assistant","name":name,"tag":"helper","request_key":id}),
                    10,
                    Some(id),
                )
                .unwrap();
        }
        let row = f.store.agent_row(a).unwrap().unwrap();
        let mut foreign = f.store.agent_claims(b).unwrap();
        foreign[0].released_at_ms = Some(20);
        let bad = AgentChangeEntry::new("agent.rename", row.clone(), foreign.clone());
        let before = image(&f);
        let agents_before = f.store.agent_snapshot().unwrap();
        let error = f
            .store
            .apply_remote_entry(&envelope(1, &bad, false), None)
            .unwrap_err();
        assert!(error.to_string().starts_with("apply_failed"));
        assert_eq!(image(&f), before);
        assert_eq!(
            serde_json::to_value(f.store.agent_snapshot().unwrap()).unwrap(),
            serde_json::to_value(&agents_before).unwrap()
        );
        // Renaming the owner field cannot disguise a claim id belonging to B.
        foreign[0].agent_id = a.into();
        let disguised = AgentChangeEntry::new("agent.rename", row.clone(), foreign);
        assert!(f
            .store
            .apply_remote_entry(&envelope(1, &disguised, false), None)
            .is_err());
        assert_eq!(
            serde_json::to_value(f.store.agent_snapshot().unwrap()).unwrap(),
            serde_json::to_value(&agents_before).unwrap()
        );
        let mut own = f.store.agent_claims(a).unwrap();
        own[0].released_at_ms = Some(20);
        let no_active = AgentChangeEntry::new("agent.rename", row.clone(), own.clone());
        assert!(f
            .store
            .apply_remote_entry(&envelope(1, &no_active, false), None)
            .is_err());
        assert_eq!(image(&f), before);
        assert_eq!(
            serde_json::to_value(f.store.agent_snapshot().unwrap()).unwrap(),
            serde_json::to_value(&agents_before).unwrap()
        );
        let mut retired = row.clone();
        retired.status = "retired".into();
        retired.terminal_at_ms = Some(20);
        let active_retired = AgentChangeEntry::new("agent.dispose", retired, vec![]);
        assert!(f
            .store
            .apply_remote_entry(&envelope(1, &active_retired, false), None)
            .is_err());
        assert_eq!(
            serde_json::to_value(f.store.agent_snapshot().unwrap()).unwrap(),
            serde_json::to_value(&agents_before).unwrap()
        );
        let mut replacement = own[0].clone();
        replacement.claim_id += 2;
        replacement.display_name = "Augusta".into();
        replacement.normalized_name = "augusta".into();
        replacement.claimed_at_ms = 20;
        replacement.released_at_ms = None;
        own.push(replacement);
        let mut renamed = row;
        renamed.name = "Augusta".into();
        renamed.updated_at_ms = 20;
        renamed.name_version += 1;
        let good = AgentChangeEntry::new("agent.rename", renamed, own);
        f.store
            .apply_remote_entry(&envelope(1, &good, false), None)
            .unwrap();
        assert_eq!(f.store.agent_row(a).unwrap().unwrap().name, "Augusta");
        assert_eq!(
            f.store.agent_claims(b).unwrap(),
            agents_before
                .claims
                .into_iter()
                .filter(|claim| claim.agent_id == b)
                .collect::<Vec<_>>()
        );
        check_rebuild(&f);
    }

    #[test]
    fn remote_set_namespace_entry_moves_its_own_claim_but_not_another_agents() {
        let f = Fixture::new("remote-set-namespace");
        register(&f, "pj-P", vec![], Some("W1"));
        register(&f, "pj-Q", vec![], Some("W2"));
        enable(&f);
        f.store
            .apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
            .unwrap();
        let a = "agent_0000000000000001";
        let b = "agent_0000000000000002";
        for (id, name, project) in [(a, "Ada", "pj-P"), (b, "Grace", "pj-Q")] {
            f.store
                .with_principal("test")
                .agent_mutation_with_id(
                    "agent.create",
                    json!({"role":"head","project_id":project,"name":name,"tag":"helper","request_key":id}),
                    10,
                    Some(id),
                )
                .unwrap();
        }
        let row = f.store.agent_row(a).unwrap().unwrap();
        let mut moved = row.clone();
        moved.agent_generation += 1;
        moved.updated_at_ms = 20;
        let next_claim = |claim: &crate::agent::AgentNameClaim| {
            let mut claimed = claim.clone();
            claimed.claim_id = 3;
            claimed.namespace_key = "W2".into();
            claimed.claimed_at_ms = 20;
            claimed.released_at_ms = None;
            claimed
        };
        let before = image(&f);
        // A forged move that releases B's claim, whether or not it relabels the
        // claim as A's, is refused before anything is applied.
        let mut foreign = f.store.agent_claims(b).unwrap().remove(0);
        foreign.released_at_ms = Some(20);
        let mut disguised = foreign.clone();
        disguised.agent_id = a.into();
        let own = f.store.agent_claims(a).unwrap().remove(0);
        for forged in [foreign, disguised] {
            let entry = AgentChangeEntry::new(
                "agent.set_namespace",
                moved.clone(),
                vec![forged, next_claim(&own)],
            );
            let error = f
                .store
                .apply_remote_entry(&envelope(1, &entry, false), None)
                .unwrap_err()
                .to_string();
            assert!(error.starts_with("apply_failed"), "{error}");
            assert!(
                error.contains("agent entry changes another agent's claim"),
                "{error}"
            );
            assert_eq!(image(&f), before);
        }
        // An entry that releases only A's own claim and claims A's name in W2
        // is applied. B's claim in W2, under a different name, stays active.
        let mut released = own.clone();
        released.released_at_ms = Some(20);
        let entry = AgentChangeEntry::new(
            "agent.set_namespace",
            moved.clone(),
            vec![released, next_claim(&own)],
        );
        f.store
            .apply_remote_entry(&envelope(1, &entry, false), None)
            .unwrap();
        assert_eq!(f.store.agent_row(a).unwrap().unwrap(), moved);
        assert_eq!(f.store.agent_claims(a).unwrap(), entry.claims);
        assert_eq!(f.store.agent_claims(b).unwrap()[0].released_at_ms, None);
        // The remote's own changes feed serves the received entry.
        let changes = f.store.agent_changes(0, Some(100)).unwrap();
        let last = changes.entries.last().unwrap();
        assert_eq!(last.op, "agent.set_namespace");
        assert_eq!(last.row, moved);
        assert_eq!(last.claims, entry.claims);
        // This hand-built entry moves A's claim to W2 without moving project P
        // (still in W1), so verify reports exactly that claim as off its
        // placement; rebuild still reproduces the received state.
        assert_eq!(
            f.store.verify().unwrap().mismatches,
            vec![format!("agent_claim_off_placement:{a}")]
        );
        let before = image(&f);
        assert!(f.store.rebuild().unwrap().replay.ok);
        assert_eq!(before, image(&f));
    }

    #[test]
    fn enable_marker_preserves_legacy_workspace_timestamp_then_uses_local_rules() {
        let f = Fixture::new("replay-marker");
        register(&f, "pj-P", vec![f.dir("checkout")], Some("W"));
        let root = f.dir("workspace");
        f.store
            .set_workspace_root(SetWorkspaceRootRequest {
                workspace_id: "W".into(),
                root: Some(root),
                ..Default::default()
            })
            .unwrap();
        let legacy = f
            .store
            .read(|conn| {
                conn.query_row(
                    "SELECT updated_at FROM workspace WHERE workspace_id='W'",
                    [],
                    |r| r.get::<_, i64>(0),
                )
            })
            .unwrap();
        enable(&f);
        let second = f.dir("second-workspace");
        f.store
            .set_workspace_root(SetWorkspaceRootRequest {
                workspace_id: "W".into(),
                root: Some(second.clone()),
                ..Default::default()
            })
            .unwrap();
        // Distinct deterministic timestamps prevent a same-millisecond update
        // from accidentally masking the enabled workspace timestamp rule.
        f.store.db.with_conn_fenced(|tx| {
            tx.execute("UPDATE registry_journal SET created_at=?1 WHERE op='set_workspace_root' AND seq=(SELECT MAX(seq) FROM registry_journal)",[legacy+50])?;
            tx.execute("UPDATE workspace_root SET updated_at=?1",[legacy+50])?;
            Ok(())
        }).unwrap();
        let checkout = f.dir("checkout");
        append_local(
            &f,
            "remove_root",
            json!({"projectId":"pj-P","root":checkout}),
        );
        f.store.read(|conn| {
            assert_eq!(conn.query_row("SELECT updated_at FROM workspace",[],|r| r.get::<_,i64>(0))?,legacy);
            assert_eq!(conn.query_row("SELECT COUNT(*) FROM project_root",[],|r| r.get::<_,i64>(0))?,0);
            assert_eq!(conn.query_row("SELECT stream FROM registry_journal WHERE op='set_workspace_root' ORDER BY seq DESC LIMIT 1",[],|r| r.get::<_,String>(0))?,"local");
            Ok(())
        }).unwrap();
        check_rebuild(&f);
    }

    #[test]
    fn verify_shared_history_uses_private_committed_snapshot_without_writer_lock() {
        let f = Fixture::new("shared-verify-reader");
        enable(&f);
        register(&f, "pj-P", vec![], None);
        let before = image(&f);
        let (parked, received) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        let writer = f.store.clone();
        let handle = thread::spawn(move || {
            writer.db.with_conn_fenced(|tx| {
                tx.execute("UPDATE project SET name='uncommitted'", [])?;
                parked.send(()).unwrap();
                resume.recv().unwrap();
                Err::<(), _>(rusqlite::Error::QueryReturnedNoRows)
            })
        });
        received.recv_timeout(Duration::from_secs(30)).unwrap();
        let reader = f.store.clone();
        let (done, result) = mpsc::channel();
        let verify = thread::spawn(move || done.send(reader.verify()).unwrap());
        // The writer stays parked until `release` below, so a verify that
        // waited for the writer lock could not reply before then. Collecting the
        // result first is the proof; the bound only turns that regression into
        // a failure instead of a hang, and is far longer than any honest verify.
        let observed = result.recv_timeout(Duration::from_secs(30));
        release.send(()).unwrap();
        assert!(handle.join().unwrap().is_err());
        verify.join().unwrap();
        assert!(
            observed
                .expect("verify waited for the live writer")
                .unwrap()
                .ok
        );
        assert_eq!(before, image(&f), "verify wrote the live database");
    }
}
