//! Claim views come from the hub, or from local sharing state before the hub
//! can supply a claim view.

use crate::{
    agent, computer_removal::ComputerRemoval, computer_replacement::ComputerFence, RegistryError,
    RegistryStore,
};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::Serialize;
use serde_json::Value;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CachedClaim {
    pub holder: Option<String>,
    pub epoch: i64,
    pub cut_id: Option<String>,
    pub stale: bool,
    pub integrity_failed: bool,
}

#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct NodeSelf {
    pub author: Option<String>,
    pub display_name: Option<String>,
    pub sharing: String,
}

#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct AgentWhere {
    pub known: bool,
    pub status: &'static str,
    pub holder: Option<String>,
    pub holder_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub holder_box: Option<String>,
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    rest: Option<RestMarker>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub archive_id: Option<String>,
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    archive_writer: Option<ArchiveWriter>,
    pub epoch: i64,
    pub cut_id: Option<String>,
    pub read_at_ms: Option<i64>,
    pub stale: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub moving: Option<Value>,
    #[serde(rename = "moveErrors", skip_serializing_if = "Vec::is_empty")]
    pub move_errors: Vec<Value>,
    #[serde(rename = "moveWarnings", skip_serializing_if = "Vec::is_empty")]
    pub move_warnings: Vec<Value>,
    #[serde(rename = "moveDiagnostics", skip_serializing_if = "Vec::is_empty")]
    pub move_diagnostics: Vec<Value>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub waiting_modules: Vec<crate::agent_waiting::WaitingModuleStatus>,
}

#[derive(Debug, Serialize, PartialEq, Eq)]
struct RestMarker {
    rests: &'static str,
    // Older answers omit a missing box. A rest explicitly names no box.
    holder_box: Option<String>,
}

#[derive(Debug, Serialize, PartialEq, Eq)]
struct ArchiveWriter {
    archived_on: String,
    archived_on_name: Option<String>,
}

pub(crate) fn self_author(conn: &Connection) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT self_author FROM self_identity WHERE id=1",
        [],
        |row| row.get(0),
    )
    .optional()
}

/// Returns false on conflict without replacing the persisted identity. The
/// caller records that conflict in health, independently of identity-log state.
pub(crate) fn learn_self_author(
    tx: &Transaction<'_>,
    author: &str,
    now: i64,
) -> rusqlite::Result<bool> {
    if let Some(known) = self_author(tx)? {
        return Ok(known == author);
    }
    tx.execute(
        "INSERT INTO self_identity(id,self_author,learned_at_ms) VALUES(1,?1,?2)",
        params![author, now],
    )?;
    Ok(true)
}

/// The display name of the machine `holder` names. Hub records name a machine
/// by its box id, while names are recorded under the machine's identity-log
/// author, so a box id is mapped to its author through `member_box` first.
pub(crate) fn holder_name(
    conn: &Connection,
    holder: Option<&str>,
) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT display_name FROM member_name WHERE author=?1
         UNION ALL
         SELECT n.display_name FROM member_box b JOIN member_name n ON n.author=b.author
          WHERE b.box_id=?1
         LIMIT 1",
        [holder],
        |row| row.get(0),
    )
    .optional()
}

fn refusal(code: &str, detail: Option<serde_json::Value>) -> agent::AgentMutationError {
    agent::AgentMutationError {
        code: code.into(),
        message: code.into(),
        detail,
    }
}

pub(crate) fn check_hub_registration(
    tx: &Transaction<'_>,
    id: &str,
    context: &HubClaimContext<'_>,
) -> Result<(), agent::AgentMutationError> {
    let view = hub_claim_view(tx, id, context)?;
    if view.claim.integrity_failed {
        return Err(refusal("claim_integrity_failed", None));
    }
    if view.claim.stale || view.claim.epoch == 0 {
        return Err(refusal("claim_unavailable", None));
    }
    if view.archive_id.is_some() {
        return Err(refusal("agent_archived", None));
    }
    if view.status() != "held_here" {
        return Err(refusal(
            "held_elsewhere",
            Some(serde_json::json!({
                "holder":view.claim.holder,"holder_name":view.holder_name(tx)?,"epoch":view.claim.epoch
            })),
        ));
    }
    Ok(())
}

fn unclaimed(stale: bool, integrity_failed: bool) -> CachedClaim {
    CachedClaim {
        holder: None,
        epoch: 0,
        cut_id: None,
        stale,
        integrity_failed,
    }
}

impl RegistryStore {
    pub fn persisted_self_author(&self) -> Result<Option<String>, RegistryError> {
        self.read(self_author)
    }

    /// Read this machine's identity and name from the same snapshot, using
    /// the member-name lookup that supplies `agent.where`'s holder name.
    pub fn node_self(&self) -> Result<NodeSelf, RegistryError> {
        self.read(Self::node_self_on)
    }

    pub fn node_self_on(conn: &Connection) -> rusqlite::Result<NodeSelf> {
        let author = self_author(conn)?;
        let display_name = holder_name(conn, author.as_deref())?;
        let sharing = conn.query_row(
            "SELECT state FROM identity_log_state WHERE id=1",
            [],
            |row| row.get(0),
        )?;
        Ok(NodeSelf {
            author,
            display_name,
            sharing,
        })
    }

    /// Every known fleet computer as `(box_id, display_name)`, from the same
    /// `member_name`/`member_box` tables that supply `agent.where` holder names.
    /// Native hub fleets key `member_name` directly by the 32-hex box id and
    /// leave `member_box` empty; legacy migrated fleets map `author -> box_id`
    /// through `member_box`, including boxes without a display name yet.
    pub fn fleet_computer_labels(
        &self,
    ) -> Result<Vec<(String, Option<String>)>, crate::RegistryError> {
        self.read(Self::fleet_computer_labels_on)
    }

    pub fn fleet_computer_labels_on(
        conn: &Connection,
    ) -> rusqlite::Result<Vec<(String, Option<String>)>> {
        // Match `holder_name` precedence: prefer direct `member_name(author = box_id)`
        // rows written by native hub fleets, and fall back to legacy `member_box`
        // mappings only when no direct row exists for that box id.
        let mut stmt = conn.prepare(
            "SELECT n.author AS box_id, n.display_name
               FROM member_name n
              WHERE NOT EXISTS (
                  SELECT 1 FROM member_box b WHERE b.author = n.author AND b.box_id <> n.author
              )
             UNION ALL
             SELECT b.box_id, n.display_name
               FROM member_box b
               LEFT JOIN member_name n ON n.author = b.author
              WHERE NOT EXISTS (
                  SELECT 1 FROM member_name direct WHERE direct.author = b.box_id
              )
             ORDER BY 1",
        )?;
        let rows = stmt
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    /// Whereabouts based on local sharing state when no hub claim view is available.
    pub fn agent_where(&self, id: &str) -> Result<AgentWhere, agent::AgentMutationError> {
        self.agent_where_from(id, AgentWhereSource::Local)
    }

    pub fn hub_agent_where(
        &self,
        id: &str,
        context: &HubClaimContext<'_>,
    ) -> Result<AgentWhere, agent::AgentMutationError> {
        self.agent_where_from(id, AgentWhereSource::Hub(context))
    }

    pub fn agent_where_from(
        &self,
        id: &str,
        source: AgentWhereSource<'_>,
    ) -> Result<AgentWhere, agent::AgentMutationError> {
        self.read(|conn| Ok(agent_where_in(conn, id, self.is_foreign(), source)))
            .map_err(|e| {
                refusal(
                    "storage_error",
                    Some(serde_json::json!({"message":e.to_string()})),
                )
            })?
    }
}

pub(crate) struct ClaimView {
    pub known: bool,
    pub claim: CachedClaim,
    pub own: Option<String>,
    pub read_at_ms: Option<i64>,
    pub archive_id: Option<String>,
    archive_writer: Option<String>,
    holder_box: Option<String>,
    hub: bool,
}

pub struct HubClaimContext<'a> {
    pub local_box: &'a str,
    pub fresh: &'a dyn Fn(&str, Option<u64>) -> bool,
    pub holder_current: &'a dyn Fn(&str, u64, i64) -> bool,
    pub seed_expected: &'a dyn Fn(&str) -> bool,
}

/// How to interpret the local whereabouts snapshot. The hub context supplies
/// watch and membership facts, while the claim body is read from SQLite.
#[derive(Clone, Copy)]
pub enum AgentWhereSource<'a> {
    Local,
    HubStarting,
    Hub(&'a HubClaimContext<'a>),
}

pub(crate) fn hub_claim_view(
    conn: &Connection,
    id: &str,
    context: &HubClaimContext<'_>,
) -> rusqlite::Result<ClaimView> {
    let cached = crate::hub_store::kv_cached(conn, &format!("residence.{id}"))?;
    let body = cached.as_ref().and_then(|row| row.body.as_ref());
    let holder = body.and_then(|body| body["holder"].as_str());
    let archive_id = body
        .map(|body| &body["holder"])
        .filter(|holder| holder["kind"].as_str() == Some("archive"))
        .and_then(|holder| holder["archive_id"].as_str())
        .map(str::to_owned);
    // Hub residence admission checks the cached body's writer against the signed
    // header. The archive ID names the archive, not the computer that wrote it.
    let archive_writer = archive_id
        .as_ref()
        .and(body)
        .and_then(|body| body["writer"].as_str())
        .filter(|writer| crate::member_box::valid_id(writer))
        .map(str::to_owned);
    if context.local_box.is_empty() && holder.is_some() {
        return Ok(ClaimView {
            known: false,
            claim: unclaimed(true, false),
            own: None,
            read_at_ms: None,
            archive_id: None,
            archive_writer: None,
            holder_box: None,
            hub: true,
        });
    }
    let revision = cached.as_ref().map(|row| row.revision);
    let integrity = cached.as_ref().is_some_and(|row| row.integrity_failed);
    let pending = body.is_none()
        && (crate::hub_store::agent_creator(conn, id, i64::MAX)?.is_some()
            || (context.seed_expected)(id));
    let mut claim = unclaimed(pending || !(context.fresh)(id, revision), integrity);
    let mut holder_box = None;
    if let Some(body) = body {
        claim.holder = holder.map(str::to_owned);
        claim.epoch = body["gen"].as_i64().unwrap_or_default();
        claim.cut_id = body["cut_id"].as_str().map(str::to_owned);
        // The local box knows its own ID even before the roster loads.
        holder_box = if holder == Some(context.local_box) {
            Some(context.local_box.to_owned())
        } else if let Some(holder) = holder {
            let applied = conn.query_row(
                "SELECT last_applied_position FROM identity_log_state WHERE id=1",
                [],
                |row| row.get(0),
            )?;
            (context.holder_current)(
                holder,
                body["holder_ep"].as_u64().unwrap_or_default(),
                applied,
            )
            .then(|| holder.to_owned())
        } else {
            None
        };
    }
    Ok(ClaimView {
        known: cached.is_some() || !claim.stale,
        own: if body.is_none() || holder_box.is_some() {
            Some(context.local_box.to_owned())
        } else {
            None
        },
        claim,
        read_at_ms: cached.and_then(|row| row.read_at_ms),
        archive_id,
        archive_writer,
        holder_box,
        hub: true,
    })
}

impl ClaimView {
    pub fn status(&self) -> &'static str {
        if self.archive_id.is_some() {
            "archived"
        } else if self.claim.epoch == 0 {
            "unclaimed"
        } else if self.claim.holder.is_some() && self.claim.holder == self.own {
            "held_here"
        } else {
            "held_elsewhere"
        }
    }

    pub fn holder_name(&self, conn: &Connection) -> rusqlite::Result<Option<String>> {
        if self.own.is_some() || self.hub {
            holder_name(conn, self.claim.holder.as_deref())
        } else {
            Ok(None)
        }
    }
}

/// `agent.where` and `agent.session_residence` share the sharing fallback and holder comparison.
pub(crate) fn load_claim_view(conn: &Connection, foreign: bool) -> rusqlite::Result<ClaimView> {
    // Only a local, disabled store can rule out a holder without a hub watch.
    let sharing_off = !foreign
        && conn
            .query_row(
                "SELECT state='disabled' FROM identity_log_state WHERE id=1",
                [],
                |r| r.get::<_, bool>(0),
            )
            .optional()?
            .unwrap_or(false);
    Ok(ClaimView {
        known: sharing_off,
        claim: unclaimed(!sharing_off, false),
        own: None,
        read_at_ms: None,
        archive_id: None,
        archive_writer: None,
        holder_box: None,
        hub: false,
    })
}

/// A stopped hub watch cannot refresh a claim, but its last accepted body
/// still distinguishes a Fonso here from one that has moved or been archived.
pub(crate) fn resting_claim_view(
    conn: &Connection,
    id: &str,
    removal: &ComputerRemoval,
) -> rusqlite::Result<ClaimView> {
    let cached = crate::hub_store::kv_cached(conn, &format!("residence.{id}"))?;
    let body = cached.as_ref().and_then(|row| row.body.as_ref());
    if body.is_none() {
        return load_claim_view(conn, false);
    }
    let holder = body
        .and_then(|body| body["holder"].as_str())
        .map(str::to_owned);
    let local_box = crate::member_box::own_row(conn)?
        .map(|row| row.box_id)
        .or_else(|| removal.local_box.clone());
    let archive_id = body
        .filter(|body| body["holder"]["kind"].as_str() == Some("archive"))
        .and_then(|body| body["holder"]["archive_id"].as_str())
        .map(str::to_owned);
    let archive_writer = archive_id
        .as_ref()
        .and(body)
        .and_then(|body| body["writer"].as_str())
        .filter(|writer| crate::member_box::valid_id(writer))
        .map(str::to_owned);
    let holder_box = if let Some(holder) = &holder {
        (Some(holder) == local_box.as_ref()
            || crate::hub_store::active_hub_members(conn)?.contains(holder))
        .then(|| holder.clone())
    } else {
        None
    };
    Ok(ClaimView {
        known: body.is_some(),
        claim: CachedClaim {
            epoch: body
                .and_then(|body| body["gen"].as_i64())
                .unwrap_or_default(),
            cut_id: body
                .and_then(|body| body["cut_id"].as_str())
                .map(str::to_owned),
            holder,
            stale: true,
            // A rejected revision cannot displace the last accepted body.
            integrity_failed: false,
        },
        own: local_box,
        read_at_ms: cached.and_then(|row| row.read_at_ms),
        archive_id,
        archive_writer,
        holder_box,
        hub: true,
    })
}

impl ClaimView {
    pub(crate) fn can_rest(&self) -> bool {
        self.archive_id.is_none() && (self.claim.holder.is_none() || self.claim.holder == self.own)
    }
}

pub(crate) fn count_resting_fonsos(
    conn: &Connection,
    removal: &ComputerRemoval,
) -> rusqlite::Result<usize> {
    let mut statement = conn.prepare("SELECT agent_id FROM agent WHERE terminal_reason IS NULL")?;
    let mut rows = statement.query([])?;
    let mut count = 0;
    while let Some(row) = rows.next()? {
        let id: String = row.get(0)?;
        if resting_claim_view(conn, &id, removal)?.can_rest()
            && crate::move_store::where_moves(conn, &id)?.0.is_none()
        {
            count += 1;
        }
    }
    Ok(count)
}

pub(crate) fn agent_where_in(
    conn: &Connection,
    id: &str,
    foreign: bool,
    source: AgentWhereSource<'_>,
) -> Result<AgentWhere, agent::AgentMutationError> {
    let row = agent::load_row(conn, id)?.ok_or_else(|| refusal("unknown_agent", None))?;
    if let Some(gone) = row.gone() {
        return Err(refusal("gone", Some(gone)));
    }
    let fence = if foreign {
        None
    } else {
        crate::computer_replacement::read_fence(conn)?
    };
    let rest = match fence {
        Some(ComputerFence::Replaced(replacement)) => {
            let epoch = crate::hub_store::kv_cached(conn, &format!("residence.{id}"))?
                .and_then(|row| row.body)
                .and_then(|body| body["gen"].as_i64())
                .unwrap_or_default()
                .max(1);
            return Ok(AgentWhere {
                known: true,
                status: "held_elsewhere",
                holder: None,
                holder_name: replacement.by,
                holder_box: None,
                rest: None,
                archive_id: None,
                archive_writer: None,
                epoch,
                cut_id: None,
                read_at_ms: None,
                stale: false,
                moving: None,
                move_errors: Vec::new(),
                move_warnings: Vec::new(),
                move_diagnostics: Vec::new(),
                waiting_modules: Vec::new(),
            });
        }
        Some(ComputerFence::Removed(row)) => Some(row),
        None => None,
    };
    let view = match (rest.as_ref(), source) {
        (Some(row), _) => resting_claim_view(conn, id, row)?,
        (_, AgentWhereSource::Local) => load_claim_view(conn, foreign)?,
        (_, AgentWhereSource::Hub(context)) => hub_claim_view(conn, id, context)?,
        // Until the residence watch starts, neither a cached holder nor local
        // move rows can say where the hub holds the Fonso.
        (_, AgentWhereSource::HubStarting) => {
            return Ok(AgentWhere {
                known: false,
                status: "unclaimed",
                holder: None,
                holder_name: None,
                holder_box: None,
                rest: None,
                archive_id: None,
                archive_writer: None,
                epoch: 0,
                cut_id: None,
                read_at_ms: None,
                stale: true,
                moving: None,
                move_errors: Vec::new(),
                move_warnings: Vec::new(),
                move_diagnostics: Vec::new(),
                waiting_modules: Vec::new(),
            });
        }
    };
    if view.claim.integrity_failed {
        return Err(refusal("claim_integrity_failed", None));
    }
    let (moving, move_errors, move_warnings, move_diagnostics) =
        crate::move_store::where_moves(conn, id)?;
    let resting = rest.is_some() && moving.is_none() && view.can_rest();
    let status = if resting {
        "held_elsewhere"
    } else {
        view.status()
    };
    let holder_name = if resting {
        None
    } else {
        view.holder_name(conn)?
    };
    let archive_writer = if let Some(writer) = view.archive_writer {
        Some(ArchiveWriter {
            archived_on_name: self::holder_name(conn, Some(&writer))?,
            archived_on: writer,
        })
    } else {
        None
    };
    let claim = view.claim;
    Ok(AgentWhere {
        known: resting || view.known,
        status,
        holder_name,
        archive_id: view.archive_id,
        archive_writer,
        holder_box: if resting {
            None
        } else if view.hub {
            view.holder_box
        } else {
            crate::member_box::lookup(conn, claim.holder.as_deref())?
        },
        holder: if resting { None } else { claim.holder },
        rest: resting.then_some(RestMarker {
            rests: crate::computer_removal::REST_REASON,
            holder_box: None,
        }),
        epoch: claim.epoch,
        cut_id: claim.cut_id,
        read_at_ms: view.read_at_ms,
        stale: !resting && claim.stale,
        moving,
        move_errors,
        move_warnings,
        move_diagnostics,
        waiting_modules: if status == "held_here" {
            crate::agent_waiting::waiting_modules(conn, id)?
        } else {
            Vec::new()
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SessionRegistration;
    use std::sync::atomic::{AtomicU64, Ordering};
    const ID: &str = "agent_0123456789abcdef";
    const SELF: &str = "01010101010101010101010101010101";
    const OTHER: &str = "02020202020202020202020202020202";
    static NEXT: AtomicU64 = AtomicU64::new(0);

    struct Fixture {
        store: RegistryStore,
        descriptor: cortexkit_store::StorageDescriptor,
        _cleanup: crate::scratch_cleanup::ScratchCleanup,
    }
    impl Fixture {
        fn new() -> Self {
            let root = std::env::temp_dir().join(format!(
                "claim-cache-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            let descriptor = cortexkit_store::StorageDescriptor {
                module_id: "entorhinal-test".into(),
                storage_namespace: "claims".into(),
                isolation: cortexkit_store::Isolation::Module,
                backend: cortexkit_store::StorageBackend::Sqlite {
                    path: root.join("store.db").to_string_lossy().into_owned(),
                },
            };
            let store = RegistryStore::open(&descriptor).unwrap();
            store.db.with_conn_fenced(|tx| {
                tx.execute("INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms) VALUES(?1,'Ada','test','assistant',1,1)", [ID])?;
                tx.execute("INSERT INTO registry_journal(op,payload_json) VALUES(?1,'{}')", [agent::IDENTITY_MARKER_OP])?;
                Ok(())
            }).unwrap();
            Self {
                store,
                descriptor,
                _cleanup: crate::scratch_cleanup::ScratchCleanup(root),
            }
        }
        fn observe(&self, revision: u64, holder: &str) {
            let body =
                serde_json::json!({"holder":holder,"holder_ep":1,"gen":revision,"cut_id":"cut"});
            self.store
                .record_hub_kv(
                    &format!("residence.{ID}"),
                    revision,
                    Some((b"value", Some(&body))),
                    9,
                )
                .unwrap();
        }

        fn register(&self) -> Result<crate::SessionBinding, agent::AgentMutationError> {
            self.store
                .register_session_with_claim(&registration(), Some(&ready_context()))
        }
    }

    fn ready_context() -> HubClaimContext<'static> {
        HubClaimContext {
            local_box: SELF,
            fresh: &|_, _| true,
            holder_current: &|_, episode, _| episode == 1,
            seed_expected: &|_| false,
        }
    }
    fn registration() -> SessionRegistration<'static> {
        SessionRegistration {
            role: None,
            agent_id: ID,
            ref_kind: "test",
            session_ref: "ref",
            harness: "pi",
            session_id: "session",
            project_root: Some("/project"),
            registered_by: "host",
            runner: Some("host"),
            network: None,
            now_ms: 10,
        }
    }
    fn hub_startup_where(holder: &str, local_box: &str) -> Value {
        let f = Fixture::new();
        let body = serde_json::json!({"holder":holder,"holder_ep":1,"gen":1,"cut_id":"cut"});
        f.store
            .record_hub_kv(
                &format!("residence.{ID}"),
                1,
                Some((b"value", Some(&body))),
                9,
            )
            .unwrap();
        let context = HubClaimContext {
            local_box,
            fresh: &|_, _| false,
            holder_current: &|_, _, _| false,
            seed_expected: &|_| false,
        };
        serde_json::to_value(f.store.hub_agent_where(ID, &context).unwrap()).unwrap()
    }

    #[test]
    fn hub_where_own_holder_before_membership_is_held_here_but_stale() {
        assert_eq!(
            hub_startup_where(SELF, SELF),
            serde_json::json!({"known":true,"status":"held_here","holder":SELF,"holder_name":null,
                "holder_box":SELF,"epoch":1,"cut_id":"cut","read_at_ms":9,"stale":true})
        );
    }

    #[test]
    fn hub_where_holder_with_unknown_local_box_is_unclaimed_and_stale() {
        assert_eq!(
            hub_startup_where(SELF, ""),
            serde_json::json!({"known":false,"status":"unclaimed","holder":null,"holder_name":null,
                "epoch":0,"cut_id":null,"read_at_ms":null,"stale":true})
        );
    }

    #[test]
    fn hub_where_other_holder_before_membership_is_held_elsewhere_without_holder_box() {
        assert_eq!(
            hub_startup_where(OTHER, SELF),
            serde_json::json!({"known":true,"status":"held_elsewhere","holder":OTHER,"holder_name":null,
                "epoch":1,"cut_id":"cut","read_at_ms":9,"stale":true})
        );
    }

    #[test]
    fn hub_where_archived_omits_writer_fields_without_a_box_id() {
        use serde_json::json;

        let f = Fixture::new();
        let key = format!("residence.{ID}");
        for (index, writer) in [
            None,
            Some(json!(7)),
            Some(json!("legacy")),
            Some(json!("A".repeat(32))),
        ]
        .into_iter()
        .enumerate()
        {
            let mut body =
                json!({"holder":{"kind":"archive","archive_id":"ab".repeat(16)},"gen":2});
            if let Some(writer) = writer {
                body["writer"] = writer;
            }
            f.store
                .record_hub_kv(&key, index as u64 + 1, Some((b"value", Some(&body))), 9)
                .unwrap();
            let row = serde_json::to_value(f.store.hub_agent_where(ID, &ready_context()).unwrap())
                .unwrap();
            assert_eq!(row["status"], "archived");
            assert!(row.get("archived_on").is_none());
            assert!(row.get("archived_on_name").is_none());
        }
    }

    /// Hub records name the holder by box id; its display name is recorded under
    /// the machine's author, so the reply must find it through `member_box`.
    #[test]
    fn hub_where_names_a_box_holder_through_its_author() {
        let f = Fixture::new();
        let author = "a".repeat(32);
        f.store
            .db
            .with_conn_fenced(|tx| {
                tx.execute("INSERT INTO member_box VALUES(?1,?2)", [&author, OTHER])?;
                tx.execute("INSERT INTO member_name VALUES(?1,'Studio')", [&author])?;
                Ok(())
            })
            .unwrap();
        let body = serde_json::json!({"holder":OTHER,"holder_ep":1,"gen":1,"cut_id":"cut"});
        f.store
            .record_hub_kv(
                &format!("residence.{ID}"),
                1,
                Some((b"value", Some(&body))),
                9,
            )
            .unwrap();
        let context = HubClaimContext {
            local_box: SELF,
            fresh: &|_, _| true,
            holder_current: &|holder, episode, _| holder == OTHER && episode == 1,
            seed_expected: &|_| false,
        };
        let row = f.store.hub_agent_where(ID, &context).unwrap();
        assert_eq!(row.status, "held_elsewhere");
        assert_eq!(row.holder_name.as_deref(), Some("Studio"));
    }

    #[test]
    fn fleet_computer_labels_reads_native_hub_names_and_legacy_member_box() {
        let f = Fixture::new();
        let legacy_author = "c".repeat(32);
        let legacy_box = "d".repeat(32);
        let unnamed_author = "e".repeat(32);
        let unnamed_box = "f".repeat(32);
        f.store
            .db
            .with_conn_fenced(|tx| {
                // Native hub fleets write member_name keyed directly by the
                // 32-hex box id and leave member_box empty.
                tx.execute(
                    "INSERT INTO member_name VALUES(?1,'Kitchen table'),(?2,'Garden shed')",
                    [SELF, OTHER],
                )?;
                // Legacy migrated fleets map an author to a separate box id;
                // the label must appear once under the box id, not duplicated.
                // When a migrated box later publishes a direct native-hub name,
                // the direct row wins (matching `holder_name`).
                let upgraded_author = "9".repeat(32);
                let upgraded_box = "8".repeat(32);
                tx.execute(
                    "INSERT INTO member_box VALUES(?1,?2),(?3,?4),(?5,?6)",
                    [
                        &legacy_author,
                        &legacy_box,
                        &unnamed_author,
                        &unnamed_box,
                        &upgraded_author,
                        &upgraded_box,
                    ],
                )?;
                tx.execute(
                    "INSERT INTO member_name VALUES(?1,'Legacy Studio'),(?2,'Old Name'),(?3,'New Name')",
                    [&legacy_author, &upgraded_author, &upgraded_box],
                )?;
                Ok(())
            })
            .unwrap();
        let mut labels = f.store.fleet_computer_labels().unwrap();
        labels.sort();
        let mut expected = vec![
            (SELF.to_owned(), Some("Kitchen table".to_owned())),
            (OTHER.to_owned(), Some("Garden shed".to_owned())),
            (legacy_box, Some("Legacy Studio".to_owned())),
            (unnamed_box, None),
            ("8".repeat(32), Some("New Name".to_owned())),
        ];
        expected.sort();
        assert_eq!(labels, expected);
    }

    #[test]
    fn self_author_conflict_never_overwrites_identity_or_journals() {
        let f = Fixture::new();
        let generation = f.store.generation().unwrap();
        assert!(f.store.learn_verified_self_author(SELF, 9).unwrap());
        assert!(!f.store.learn_verified_self_author(OTHER, 9).unwrap());
        assert_eq!(
            f.store.persisted_self_author().unwrap().as_deref(),
            Some(SELF)
        );
        assert_eq!(f.store.generation().unwrap(), generation);
    }
    #[test]
    fn where_wire_nulls_known_status_integrity_and_restart() {
        let f = Fixture::new();
        // With sharing never turned on, no other machine can hold the agent, so an
        // absent claim is a verified "unclaimed". Core's head registration
        // accepts exactly this shape.
        assert_eq!(serde_json::to_string(&f.store.agent_where(ID).unwrap()).unwrap(),"{\"known\":true,\"status\":\"unclaimed\",\"holder\":null,\"holder_name\":null,\"epoch\":0,\"cut_id\":null,\"read_at_ms\":null,\"stale\":false}");
        // Without a selected backend, an absent claim is unknown while
        // enabling or after the hub snapshot is installed.
        for (state, enable_id, base) in [
            ("enabling", Some("native-plan"), None),
            ("enabled", None, Some(0)),
        ] {
            f.store
                .db
                .with_conn_fenced(|tx| {
                    tx.execute(
                        "UPDATE identity_log_state SET state=?1,enable_id=?2,hub_log_base=?3 WHERE id=1",
                        rusqlite::params![state, enable_id, base],
                    )?;
                    Ok(())
                })
                .unwrap();
            assert_eq!(serde_json::to_string(&f.store.agent_where(ID).unwrap()).unwrap(),"{\"known\":false,\"status\":\"unclaimed\",\"holder\":null,\"holder_name\":null,\"epoch\":0,\"cut_id\":null,\"read_at_ms\":null,\"stale\":true}", "{state}");
        }
        let key = format!("residence.{ID}");
        let observe = |revision, holder| {
            let body =
                serde_json::json!({"holder":holder,"holder_ep":1,"gen":revision,"cut_id":"cut"});
            f.store
                .record_hub_kv(&key, revision, Some((b"value", Some(&body))), 9)
                .unwrap();
        };
        let context = HubClaimContext {
            local_box: SELF,
            fresh: &|_, _| true,
            holder_current: &|holder, episode, _| holder == OTHER && episode == 1,
            seed_expected: &|_| false,
        };
        observe(1, OTHER);
        f.store
            .db
            .with_conn_fenced(|tx| {
                tx.execute("INSERT INTO member_name VALUES(?1,'Studio')", [OTHER])?;
                Ok(())
            })
            .unwrap();
        let row = f.store.hub_agent_where(ID, &context).unwrap();
        assert_eq!(row.status, "held_elsewhere");
        assert_eq!(row.holder_name.as_deref(), Some("Studio"));
        observe(2, SELF);
        let descriptor = f.descriptor.clone();
        drop(f.store);
        let store = RegistryStore::open(&descriptor).unwrap();
        assert_eq!(
            store.hub_agent_where(ID, &context).unwrap().status,
            "held_here"
        );
        store.record_hub_kv(&key, 3, None, 11).unwrap();
        assert_eq!(
            store.hub_agent_where(ID, &context).unwrap_err().code,
            "claim_integrity_failed"
        );
        drop(store);
    }
    #[test]
    fn where_fallback_ignores_residence_until_selected() {
        let f = Fixture::new();
        f.observe(1, SELF);
        assert_eq!(
            f.store
                .hub_agent_where(ID, &ready_context())
                .unwrap()
                .status,
            "held_here"
        );
        for (state, base, known) in [("disabled", None, true), ("enabled", Some(0), false)] {
            f.store
                .db
                .with_conn_fenced(|tx| {
                    tx.execute(
                        "UPDATE identity_log_state SET state=?1,hub_log_base=?2 WHERE id=1",
                        params![state, base],
                    )?;
                    Ok(())
                })
                .unwrap();
            let row = f.store.agent_where(ID).unwrap();
            assert_eq!(
                (row.status, row.epoch, row.known, row.stale),
                ("unclaimed", 0, known, !known)
            );
            assert_eq!(
                (row.holder, row.holder_name, row.cut_id, row.read_at_ms),
                (None, None, None, None)
            );
        }
    }

    #[test]
    fn register_claim_admission_checks_integrity_before_holder_and_binding() {
        let f = Fixture::new();
        assert_eq!(f.register().unwrap_err().code, "claim_unavailable");
        f.observe(1, SELF);
        f.register().unwrap();
        f.observe(2, OTHER);
        let error = f.register().unwrap_err();
        assert_eq!(error.code, "held_elsewhere");
        assert_eq!(
            error.detail,
            Some(serde_json::json!({"holder":OTHER,"holder_name":null,"epoch":2}))
        );
        f.store
            .record_hub_kv(&format!("residence.{ID}"), 3, None, 10)
            .unwrap();
        assert_eq!(f.register().unwrap_err().code, "claim_integrity_failed");
        f.observe(4, SELF);
        f.register().unwrap();
    }
    #[test]
    fn registration_does_not_assume_a_holder_without_local_box_is_here() {
        let f = Fixture::new();
        f.observe(1, SELF);
        let context = HubClaimContext {
            local_box: "",
            ..ready_context()
        };
        assert_eq!(
            f.store
                .register_session_with_claim(&registration(), Some(&context))
                .unwrap_err()
                .code,
            "claim_unavailable"
        );
        assert_eq!(
            f.store
                .agent_where("agent_ffffffffffffffff")
                .unwrap_err()
                .code,
            "unknown_agent"
        );
        f.store
            .db
            .with_conn_fenced(|tx| {
                tx.execute(
                    "UPDATE agent SET terminal_reason='retired',terminal_at_ms=2 WHERE agent_id=?1",
                    [ID],
                )?;
                Ok(())
            })
            .unwrap();
        assert_eq!(f.store.agent_where(ID).unwrap_err().code, "gone");
        assert_eq!(f.register().unwrap_err().code, "gone");
    }
    #[test]
    fn registration_snapshot_excludes_a_cache_write_started_after_claim_read() {
        let f = Fixture::new();
        f.observe(1, SELF);
        let writer = f.store.clone();
        let (start, started) = std::sync::mpsc::channel();
        let (done, completed) = std::sync::mpsc::channel();

        // Start the competing hub observation while registration checks the
        // already-read claim. It must wait for registration's transaction.
        let thread = f
            .store
            .db
            .with_conn_fenced(|tx| {
                let thread = std::thread::spawn(move || {
                    start.send(()).unwrap();
                    let body = serde_json::json!({"holder":OTHER,"holder_ep":1,"gen":2});
                    writer
                        .record_hub_kv(
                            &format!("residence.{ID}"),
                            2,
                            Some((b"new value", Some(&body))),
                            20,
                        )
                        .unwrap();
                    done.send(()).unwrap();
                });
                let fresh = |_: &str, revision| {
                    assert_eq!(revision, Some(1));
                    started.recv().unwrap();
                    assert!(matches!(
                        completed.try_recv(),
                        Err(std::sync::mpsc::TryRecvError::Empty)
                    ));
                    true
                };
                let context = HubClaimContext {
                    fresh: &fresh,
                    ..ready_context()
                };
                assert!(RegistryStore::register_session_in(
                    tx,
                    &registration(),
                    &mut Vec::new(),
                    Some(&context),
                    None
                )
                .is_ok());
                Ok(thread)
            })
            .unwrap();
        thread.join().unwrap();
        assert_eq!(f.register().unwrap_err().code, "held_elsewhere");
        assert_eq!(
            f.store
                .session_binding_for("pi", "session")
                .unwrap()
                .unwrap()
                .agent_id,
            ID
        );
    }
}
