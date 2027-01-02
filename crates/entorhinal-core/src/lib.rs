#![deny(unsafe_code)]

//! Domain logic and persistence for the fleet project/workspace registry.
//!
//! This crate knows nothing about subc. The module-facing crate opens the store
//! after HELLO_ACK and calls these synchronous query methods from its handlers.

use std::{
    fmt,
    path::{Component, Path, PathBuf},
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};

use blake3::Hasher;
use cortexkit_paths::ProjectRootId;
use cortexkit_store::{
    open_sqlite, DriveCacheFlush, HarmlessStep, MarkedChain, MarkedOutcome, Migration, SqliteStore,
    StorageDescriptor, StoreError,
};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::Serialize;

pub mod agent;
pub mod agent_data_refs;
pub mod agent_waiting;
mod agents_ever_here;
mod binding;
pub mod catalog;
pub mod catalog_agent;
pub mod catalog_auto_updates;
pub mod catalog_blob;
pub mod catalog_browse;
#[cfg(test)]
mod catalog_browse_tests;
pub mod catalog_cutover;
pub mod catalog_default_install;
pub mod catalog_defaults;
pub mod catalog_freshness;
pub mod catalog_grants;
pub mod catalog_install_target;
pub mod catalog_installed;
pub mod catalog_pin_source;
mod catalog_registry_keys;
pub mod catalog_remove;
mod catalog_replay;
pub mod catalog_resolution;
pub mod catalog_review_v2;
pub mod catalog_trust;
pub mod catalog_updates;
pub mod catalog_use;
pub mod claim_cache;
pub mod computer_removal;
pub mod computer_replacement;
pub mod context;
pub mod current_sessions;
mod derived_tables;
pub mod folder_approval;
pub mod grant_revoke;
pub mod mail_assignments;
mod memory;
pub mod project_folder;
pub mod project_kind;
pub mod project_pack;
pub mod project_removal_receipt;
pub mod project_remove;
pub mod project_removed;
#[cfg(test)]
mod project_removed_tests;
pub mod prompt_text;
pub mod theme_install;
pub mod workspace_approval;
pub use memory::SetProjectDomainRequest;
pub mod enable_state;
mod first_list_place;
pub mod hub_join;
pub mod hub_leave;
pub mod hub_move;
pub mod hub_own_start;
pub mod hub_reconcile;
pub mod hub_recovery;
pub mod hub_store;
mod legacy_sharing;
pub use legacy_sharing::{open_immutable_store, recorded_schema_version};
mod log_schema;
mod member_box;
pub mod move_record;
pub mod move_store;
mod mutations;
mod ownership;
pub mod placement;
mod project_move;
mod project_unplace;
pub use agent::supervisors::CrossingLink;
#[cfg(feature = "test-fixtures")]
mod memory_benchmark;
mod read_connection;
pub mod record_creation;
pub mod register_many;
pub mod relocate_root;
pub mod remote_apply;
pub mod retired_chats;
pub mod role_cache;
mod root_keys;
mod root_revision;
mod rootless;
pub use rootless::PROJECT_ROOTLESS_OP;
pub mod causes;
pub mod folder_presence;
pub mod restored_joins;
pub mod session_carry;
pub mod session_lifecycle;
pub mod session_network;
mod session_notify;
mod session_registration_revision;
pub mod session_residence;
pub mod shared_entry;
mod sql_integer;
pub mod store_damage;
pub mod store_origin;
pub mod store_restore;
#[cfg(test)]
mod store_restore_tests;
pub mod unmanaged;
pub mod user_profile;
mod volume_uuid;
mod where_notify;
#[cfg(test)]
mod workspace_document_history_tests;
pub use binding::*;
pub use mutations::*;
pub use ownership::{ResolveRemoteReply, ResolveRemoteStatus, SetOwnedRemotesRequest};
pub use project_unplace::{
    WorkspaceAssignmentPlan, WorkspaceAssignmentPrecheck, WorkspaceAssignmentRequest,
    UNPLACE_PROJECT_OP,
};
pub use root_keys::{
    AttachRootPreview, AttachRootRequest, RefreshRootKeyRequest, ResolveRootKeyReply,
    ResolveRootKeyRequest, RootKey,
};
pub use session_lifecycle::{
    AgentSession, AgentSessionPage, GoneSession, RunnerSessionBinding, SessionCursor, SessionEnd,
    SESSION_RETENTION_MS,
};
pub use session_network::{
    NetworkChange, NetworkEntry, NetworkStamp, NETWORK_ABSENT, NETWORK_HISTORY_MAX,
};
pub use session_notify::{SessionChangeKey, SessionChanges};

// The schema-migration namespace, NOT the module id, and deliberately left as
// "projects" while the module id moved to "entorhinal".
//
// This value is recorded in the store's own migration ledger, so changing it
// makes an existing database look unmigrated and re-runs migration 1 against
// tables that already exist. It is unsafe to change once any store exists, and
// changing it here would buy nothing: it is never seen outside the database
// file. A consumer dials the module id; nothing dials this.
const MIGRATION_NAMESPACE: &str = "projects";

/// The complete v1 projection schema. Production mutations write through
/// [`RegistryStore`]'s fenced mutation path in mutations.rs (journal append +
/// projection writes in one transaction); [`RegistryStore::apply_entry`]
/// so the journal append and projection update share one transaction.
pub const V1_SCHEMA: &str = r#"
CREATE TABLE registry_journal (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    op TEXT,
    payload_json TEXT,
    actor TEXT,
    request_key TEXT UNIQUE NULL,
    created_at INTEGER,
    response_json TEXT NULL
);

CREATE TABLE workspace (
    workspace_id TEXT PRIMARY KEY,
    name TEXT,
    created_at INTEGER,
    updated_at INTEGER
);

CREATE TABLE workspace_member (
    workspace_id TEXT REFERENCES workspace(workspace_id),
    ref_kind TEXT CHECK(ref_kind IN ('local','remote')),
    device_fingerprint TEXT NOT NULL,
    project_id TEXT NOT NULL,
    PRIMARY KEY (workspace_id, ref_kind, device_fingerprint, project_id),
    UNIQUE (ref_kind, device_fingerprint, project_id),
    CHECK ((ref_kind = 'local' AND device_fingerprint = '') OR
           (ref_kind = 'remote' AND device_fingerprint <> ''))
);

CREATE TABLE project (
    project_id TEXT PRIMARY KEY,
    name TEXT,
    implicit INTEGER NOT NULL DEFAULT 0,
    seed_identity TEXT NULL,
    created_at INTEGER,
    updated_at INTEGER
);

CREATE TABLE project_workspace (
    project_id TEXT PRIMARY KEY REFERENCES project(project_id),
    workspace_id TEXT REFERENCES workspace(workspace_id)
);

CREATE TABLE project_root (
    canonical_root TEXT PRIMARY KEY,
    project_id TEXT REFERENCES project(project_id),
    added_at INTEGER
);

CREATE TABLE derived_root_parent (
    canonical_parent TEXT PRIMARY KEY, project_id TEXT REFERENCES project(project_id)
);

CREATE TABLE project_alias (
    old_id TEXT PRIMARY KEY,
    project_id TEXT REFERENCES project(project_id),
    created_at INTEGER
);
"#;

/// Migration 2: a workspace may name its root directory. Set only by the
/// operator through `set_workspace_root`, never derived from member paths, so
/// NULL means "no root" and a reader must not guess one.
pub const V2_WORKSPACE_ROOT: &str = "ALTER TABLE workspace ADD COLUMN root TEXT NULL;";

/// Existing journal rows retain NULL; all new writers supply their principal.
pub const V5_JOURNAL_PRINCIPAL: &str =
    "ALTER TABLE registry_journal ADD COLUMN principal TEXT NULL;";

/// Migration 8: the agent session, claim, role and member-name tables.
///
/// Every table here except `member_name` is machine-local: none is listed in
/// the derived-table set that `verify` and `rebuild` replay, none is written
/// through `registry_journal`, and none is ever sent to the identity log.
/// `member_name` holds display names learned from the shared identity log,
/// keyed by the author pseudonym engram returns.
///
/// - `session_binding` maps an agent's session reference (`ref_kind`, `ref`)
///   to the host session that runs it (`harness`, `session_id`), recording
///   which reserved capability registered it. A session key binds at most one
///   reference.
/// - `claim_cache` and `role_cache` cache engram's claim records for agents
///   and roles. A NULL `holder` means the record was absent.
/// - `role_take_request` remembers each operator-approved role take so a
///   retry resends the approved bytes instead of prompting again.
/// - `self_identity` holds this device's own author pseudonym, once learned.
pub const V8_AGENT_SESSIONS: &str = r#"
CREATE TABLE session_binding (
    ref_kind TEXT NOT NULL,
    ref TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    harness TEXT NOT NULL,
    session_id TEXT NOT NULL,
    registered_by TEXT NOT NULL CHECK(registered_by IN ('orchestrator','host')),
    registered_at_ms INTEGER NOT NULL,
    PRIMARY KEY (ref_kind, ref)
);
CREATE UNIQUE INDEX session_binding_session ON session_binding(harness, session_id);

CREATE TABLE claim_cache (
    agent_id TEXT PRIMARY KEY,
    holder TEXT NULL,
    epoch INTEGER NOT NULL,
    cut_id TEXT NULL,
    version INTEGER NOT NULL,
    read_at_ms INTEGER NOT NULL,
    stale INTEGER NOT NULL CHECK(stale IN (0,1)),
    integrity_failed INTEGER NOT NULL DEFAULT 0 CHECK(integrity_failed IN (0,1))
);

CREATE TABLE role_cache (
    role TEXT PRIMARY KEY,
    holder TEXT NULL,
    epoch INTEGER NOT NULL DEFAULT 0,
    source TEXT NULL CHECK(source IN ('cloud','local')),
    stale INTEGER NOT NULL DEFAULT 1 CHECK(stale IN (0,1)),
    version INTEGER NOT NULL DEFAULT 0,
    read_at_ms INTEGER NULL,
    integrity_failed INTEGER NOT NULL DEFAULT 0 CHECK(integrity_failed IN (0,1))
);

CREATE TABLE role_take_request (
    request_id TEXT PRIMARY KEY,
    role TEXT NOT NULL,
    expected_epoch INTEGER NOT NULL,
    reason TEXT NULL,
    expected_version INTEGER NOT NULL,
    body BLOB NOT NULL,
    epoch INTEGER NULL,
    created_at_ms INTEGER NOT NULL
);

CREATE TABLE self_identity (
    id INTEGER PRIMARY KEY CHECK(id = 1),
    self_author TEXT NOT NULL,
    learned_at_ms INTEGER NOT NULL
);

CREATE TABLE member_name (
    author TEXT PRIMARY KEY,
    display_name TEXT NOT NULL
);
"#;

const V28_REMOVE_ENGRAM_STATE: &str = r#"
DELETE FROM role_cache;
DROP TABLE role_take_request;
DROP TABLE claim_cache;
ALTER TABLE identity_log_state DROP COLUMN enable_backfill;
ALTER TABLE identity_log_state DROP COLUMN engram_frozen;
ALTER TABLE identity_log_state DROP COLUMN hub_quieting;
ALTER TABLE pending_entry DROP COLUMN continuation;
"#;

// Persist session registration provenance and ordering, and the plans and
// progress needed to resume installing default project memory packs.
// Repeat the role backfill for workers registered after migration 34 and before
// Prefrontal started sending their role.
const V38_SCHEMA: &str = concat!(
    r#"
ALTER TABLE session_binding ADD COLUMN registered_here INTEGER NOT NULL DEFAULT 1
    CHECK(registered_here IN (0,1));
UPDATE session_binding SET registered_here=0 WHERE registered_by='move' OR held_on IS NOT NULL;
ALTER TABLE session_binding ADD COLUMN registration_revision INTEGER NOT NULL DEFAULT 0;
CREATE TABLE session_registration_clock (
    id INTEGER PRIMARY KEY CHECK(id=1),
    revision INTEGER NOT NULL
);
INSERT INTO session_registration_clock(id,revision) VALUES(1,0);
CREATE INDEX session_binding_ended_delegated ON session_binding(ended_at_ms)
    WHERE ended_at_ms IS NOT NULL AND role='delegated';
CREATE TABLE pack_seed_attempt (
    request_key TEXT NOT NULL,
    plan_digest TEXT NOT NULL,
    plan_json TEXT NOT NULL,
    PRIMARY KEY (request_key, plan_digest)
);
CREATE TABLE pack_seed_progress (
    request_key TEXT NOT NULL,
    plan_digest TEXT NOT NULL,
    row_index INTEGER NOT NULL,
    generation INTEGER,
    PRIMARY KEY (request_key, plan_digest, row_index),
    FOREIGN KEY (request_key, plan_digest) REFERENCES pack_seed_attempt(request_key, plan_digest)
);
"#,
    session_lifecycle::delegated_session_prefix_backfill!(),
);
const MIGRATIONS: [Migration; 93] = [
    Migration {
        version: 1,
        statements: V1_SCHEMA,
    },
    Migration {
        version: 2,
        statements: V2_WORKSPACE_ROOT,
    },
    Migration {
        version: 3,
        statements: binding::V3_ROOT_BINDINGS,
    },
    Migration {
        version: 4,
        statements: agent::schema::V4_AGENT_IDENTITY,
    },
    Migration {
        version: 5,
        statements: V5_JOURNAL_PRINCIPAL,
    },
    Migration {
        version: 6,
        statements: ownership::V6_OWNED_REMOTES,
    },
    Migration {
        version: 7,
        statements: log_schema::V7_IDENTITY_LOG,
    },
    Migration {
        version: 8,
        statements: V8_AGENT_SESSIONS,
    },
    Migration {
        version: 9,
        statements: move_store::V9_AGENT_MOVES,
    },
    Migration {
        version: 10,
        statements: agent::consent::V10_CONSENT,
    },
    Migration {
        version: 11,
        statements: catalog::V11_CATALOG,
    },
    Migration {
        version: 12,
        statements: catalog_agent::V12_CATALOG_AGENT,
    },
    Migration {
        version: 13,
        statements: memory::V13_MEMORY_CONTEXT,
    },
    Migration {
        version: 14,
        statements: store_origin::V14_STORE_ORIGIN,
    },
    Migration {
        version: 15,
        statements: session_lifecycle::V15_SESSION_LIFECYCLE,
    },
    Migration {
        version: 16,
        statements: session_network::V16_SESSION_NETWORK,
    },
    Migration {
        version: 17,
        statements: session_lifecycle::V17_SESSION_LOCATION,
    },
    Migration {
        version: 18,
        statements: user_profile::V18_USER_PROFILE,
    },
    Migration {
        version: 19,
        statements: catalog::V19_CATALOG_REGISTRY_OPT_OUT,
    },
    Migration {
        version: 20,
        statements: catalog_freshness::V20_CATALOG_FRESHNESS,
    },
    Migration {
        version: 21,
        statements: placement::V21_PLACEMENT,
    },
    Migration {
        version: 22,
        statements: placement::V22_PLACEMENT_PUBLISHED,
    },
    Migration {
        version: 23,
        statements: user_profile::V23_USER_TIME_ZONE,
    },
    Migration {
        version: 24,
        statements: session_lifecycle::V24_SESSION_ROLE,
    },
    Migration {
        version: 25,
        statements: member_box::V25_MEMBER_BOX,
    },
    Migration {
        version: 26,
        statements: hub_store::V26_HUB_STORE,
    },
    Migration {
        version: 27,
        statements: pending::V27_LEGACY_REPLY_AND_QUERY_INDEXES,
    },
    Migration {
        version: 28,
        statements: V28_REMOVE_ENGRAM_STATE,
    },
    Migration {
        version: 29,
        statements: workspace_approval::V29_WORKSPACE_ROOT_APPROVAL,
    },
    Migration {
        version: 30,
        statements: hub_store::V30_HUB_MOVE,
    },
    Migration {
        version: 31,
        statements: hub_join::V31_HUB_JOIN,
    },
    Migration {
        version: 32,
        statements: project_pack::V32_PROJECT_PACK,
    },
    Migration {
        version: 33,
        statements: catalog_defaults::V33_CATALOG_DEFAULTS,
    },
    Migration {
        version: 34,
        statements: session_lifecycle::V34_DELEGATED_SESSION_PREFIX_BACKFILL,
    },
    Migration {
        version: 35,
        statements: retired_chats::V35_SESSION_ID_INDEX,
    },
    Migration {
        version: 36,
        statements: move_store::V36_AGENT_MOVE_KIND,
    },
    Migration {
        version: 37,
        statements: workspace_approval::V37_WORKSPACE_VOLUME_UUID,
    },
    Migration {
        version: 38,
        statements: V38_SCHEMA,
    },
    Migration {
        version: 39,
        statements: role_cache::V39_REMOVE_ROLE_CACHE_AND_HIRING,
    },
    Migration {
        version: 40,
        statements: catalog_agent::V40_CATALOG_CARD_PROOF,
    },
    Migration {
        version: 41,
        statements: catalog_install_target::V41_CATALOG_INSTALL_TARGET,
    },
    Migration {
        version: 42,
        statements: project_pack::V42_PROJECT_PACK_RESOLUTION,
    },
    Migration {
        version: 43,
        statements: catalog_agent::V43_CATALOG_REVIEW,
    },
    Migration {
        version: 44,
        statements: catalog_agent::V44_CATALOG_HIRE,
    },
    Migration {
        version: 45,
        statements: agent::V45_SUPERVISOR_INDEXES,
    },
    Migration {
        version: 46,
        statements: catalog_install_target::V46_CATALOG_INSTALL_REVIEW,
    },
    Migration {
        version: 47,
        statements: catalog_install_target::V47_CATALOG_INSTALL_ABILITY,
    },
    Migration {
        version: 48,
        statements: catalog_install_target::V48_CATALOG_INSTALL_SET,
    },
    Migration {
        version: 49,
        statements: catalog_use::V49_CATALOG_USE_LIFETIME,
    },
    Migration {
        version: 50,
        statements: catalog_install_target::V50_CATALOG_CUTOVER_ROWS,
    },
    Migration {
        version: 51,
        statements: catalog_cutover::V51_RETIRE_AGENT_PINS,
    },
    Migration {
        version: 52,
        statements: catalog_trust::V52_PUBLISHER_REVOCATIONS,
    },
    Migration {
        version: 53,
        statements: rootless::V53_ROOTLESS_PROJECTS,
    },
    Migration {
        version: 54,
        statements: catalog_install_target::V54_GITHUB_SKILLS,
    },
    Migration {
        version: 55,
        statements: folder_presence::V55_FOLDER_PRESENCE,
    },
    Migration {
        version: 56,
        statements: catalog_registry_keys::V56_CATALOG_REGISTRY_ROOTS,
    },
    Migration {
        version: 57,
        statements: project_folder::V57_PROJECT_FOLDER_JOBS,
    },
    Migration {
        version: 58,
        statements: catalog_review_v2::V58_CATALOG_REVIEW_V2,
    },
    Migration {
        version: 59,
        statements: catalog_default_install::V59_DEFAULT_INSTALL,
    },
    Migration {
        version: 60,
        statements: memory::V60_DROP_WORKSPACE_DOCUMENT,
    },
    Migration {
        version: 61,
        statements: binding::V61_PROJECT_FOLDER_IDENTITY,
    },
    Migration {
        version: 62,
        statements: project_folder::V62_PROJECT_FOLDER_TARGET,
    },
    Migration {
        version: 63,
        statements: catalog_updates::V63_CATALOG_UPDATES,
    },
    Migration {
        version: 64,
        statements: agent_waiting::V64_AGENT_WAITING,
    },
    Migration {
        version: 65,
        statements: agent_waiting::V65_AGENT_WAITING_REASONS,
    },
    Migration {
        version: 66,
        statements: project_removal_receipt::V66_PROJECT_REMOVAL_RECEIPT,
    },
    Migration {
        version: 67,
        statements: catalog_auto_updates::V67_AUTO_UPDATES,
    },
    Migration {
        version: 68,
        statements: agent_waiting::V68_AGENT_WAITING_IMPORT,
    },
    Migration {
        version: 69,
        statements: log_schema::V69_JOURNAL_LOOKUP_INDEXES,
    },
    Migration {
        version: 70,
        statements: register_many::V70_REGISTER_MANY_RECEIPTS,
    },
    Migration {
        version: 71,
        statements: catalog_review_v2::V71_CATALOG_REVIEW_GRANT_ID,
    },
    Migration {
        version: 72,
        statements: remote_apply::V72_MEMBER_NAME_SYNC,
    },
    Migration {
        version: 73,
        statements: agent_data_refs::V73_AGENT_DATA_REFS,
    },
    Migration {
        version: 74,
        statements: hub_store::V74_HUB_READY,
    },
    Migration {
        version: 75,
        statements: catalog_browse::V75_CATALOG_BROWSE,
    },
    Migration {
        version: 76,
        statements: computer_replacement::V76_COMPUTER_REPLACEMENT,
    },
    Migration {
        version: 77,
        statements: relocate_root::V77_PROJECT_ROOT_REPLACED,
    },
    Migration {
        version: 78,
        statements: hub_store::V78_HUB_MOVE_HOLD_KEY,
    },
    Migration {
        version: 79,
        statements: computer_replacement::V79_COMPUTER_REPLACEMENT_SAME_KEY,
    },
    Migration {
        version: 80,
        statements: hub_leave::V80_HUB_LEAVE,
    },
    Migration {
        version: 81,
        statements: hub_reconcile::V81_HUB_RECONCILE,
    },
    Migration {
        version: 82,
        statements: hub_reconcile::V82_HUB_RECONCILE_STATUS,
    },
    Migration {
        version: 83,
        statements: mail_assignments::V83_MAIL_ASSIGNMENTS,
    },
    Migration {
        version: 84,
        statements: hub_leave::V84_HUB_LEAVE_REVIEW,
    },
    Migration {
        version: 85,
        statements: mail_assignments::history::V85_MAIL_HISTORY_OUTBOX,
    },
    Migration {
        version: 86,
        statements: hub_recovery::V86_HUB_RECOVERY,
    },
    Migration {
        version: 87,
        statements: unmanaged::V87_UNMANAGED_PROJECT,
    },
    Migration {
        version: 88,
        statements: hub_recovery::V88_HUB_RECOVERY_DELIVERY,
    },
    Migration {
        version: 89,
        statements: hub_reconcile::V89_RECONCILE_FENCE,
    },
    Migration {
        version: 90,
        statements: computer_removal::V90_COMPUTER_REMOVAL,
    },
    Migration {
        version: 91,
        statements: first_list_place::V91_FIRST_LIST_PLACE,
    },
    Migration {
        version: 92,
        statements: hub_own_start::V92_HUB_OWN_START,
    },
    Migration {
        version: 93,
        statements: theme_install::V93_THEME_INSTALL,
    },
];

/// Latest registry schema version in this build.
pub const SCHEMA_VERSION: u32 = MIGRATIONS[MIGRATIONS.len() - 1].version;

/// Migration steps after which an older binary carrying `MarkedChain` can still
/// open and serve the database. Every other step counts as needed.
///
/// Never add a step here after it has shipped as needed, and never mark a step
/// that adds a fence, block, or deletion table or a journal op an older binary
/// cannot replay.
const HARMLESS_MIGRATIONS: &[HarmlessStep] = &[];

/// The registry's marked migration chain, shared by runtime opens, read-only
/// compatibility checks, and `release-manifest.json`'s `stores.store.db` floor.
pub const MIGRATION_CHAIN: MarkedChain<'static> =
    MarkedChain::new(&MIGRATIONS, HARMLESS_MIGRATIONS);

/// Compare a read-only SQLite connection against this binary's marked chain
/// without modifying the database.
pub fn check_schema_compatibility(conn: &Connection) -> Result<MarkedOutcome, StoreError> {
    MIGRATION_CHAIN.check(conn, MIGRATION_NAMESPACE)
}

/// A store opened from the descriptor resolved by subc.
#[derive(Clone)]
pub struct RegistryStore {
    // Close read-only SQLite handles before the last writer checkpoints and
    // releases its lease so a clean shutdown removes the WAL sidecars.
    reader: Arc<read_connection::ReadConnection>,
    db: Arc<store_damage::Database>,
    descriptor: Arc<StorageDescriptor>,
    store_folder: std::path::PathBuf,
    /// Whether replies carry the root-record fields and walk ancestors. Off,
    /// legacy resolution precedence is preserved and root-record fields are
    /// omitted; the shared-token worktree fallback is available in either mode.
    ids: Arc<binding::IdSource>,
    where_notifications: where_notify::WhereNotifications,
    restore_fleet_listener: Arc<Mutex<Option<where_notify::Listener>>>,
    reconcile_notifications: hub_reconcile::Notifications,
    waiting_notifications: agent_waiting::Notifications,
    session_notifications: session_notify::SessionNotifications,
    catalog_notifications: catalog_freshness::Notifications,
    foreign: Arc<std::sync::atomic::AtomicBool>,
    computer_notices: Arc<std::sync::RwLock<computer_replacement::ComputerNotices>>,
}

/// The durable local log progress. Reading status never contacts the log or
/// waits for an in-flight write's transaction.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct IdentityLogStatus {
    pub state: String,
    pub last_applied_position: i64,
    pub last_seen_head: i64,
    pub pending_write_count: i64,
}

/// A borrowed write context carrying the attested principal independently of
/// the request's actor. Nested writes use the same context, without changing
/// shared store state or allowing a request to set its principal in the body.
pub struct JournalWriter<'a> {
    store: &'a RegistryStore,
    principal: &'a str,
    /// How the caller confirmed a placement change that carries live heads'
    /// and hirees' name claims into the target workspace. Writes that carry
    /// nothing ignore it.
    confirmation: agent::PlacementConfirmation,
    /// Set only while the placement precheck runs a write on a throwaway copy
    /// of the store: the write records the operator summary of what it would
    /// carry here instead of checking `confirmation`.
    probe: Option<&'a std::cell::RefCell<Option<agent::PlacementPlan>>>,
    consent: Option<agent::consent::ConsentCommit>,
    create_avatar: Option<agent::StoredAgentAvatar>,
}

impl std::ops::Deref for JournalWriter<'_> {
    type Target = RegistryStore;

    fn deref(&self) -> &Self::Target {
        self.store
    }
}

impl fmt::Debug for RegistryStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RegistryStore")
            .field("epoch", &self.db.epoch())
            .finish_non_exhaustive()
    }
}

impl RegistryStore {
    pub fn identity_log_status(&self) -> Result<IdentityLogStatus, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT state,last_applied_position,last_seen_head,(SELECT COUNT(*) FROM pending_entry)
                 FROM identity_log_state WHERE id=1",
                [],
                |row| Ok(IdentityLogStatus {
                    state: row.get(0)?,
                    last_applied_position: row.get(1)?,
                    last_seen_head: row.get(2)?,
                    pending_write_count: row.get(3)?,
                }),
            )
        })
    }

    /// Attribute writes to a route principal. Calls directly on the store are
    /// internal writes and record `entorhinal` instead.
    pub fn with_principal<'a>(&'a self, principal: &'a str) -> JournalWriter<'a> {
        JournalWriter {
            store: self,
            principal,
            confirmation: agent::PlacementConfirmation::NotRequired,
            probe: None,
            consent: None,
            create_avatar: None,
        }
    }

    /// Open the descriptor's sqlite database, acquire its single-writer lease, and
    /// apply the namespaced schema chain exactly once.
    pub fn open(descriptor: &StorageDescriptor) -> Result<Self, RegistryError> {
        let flush = cfg!(any(test, feature = "test-fixtures")).then_some(DriveCacheFlush::Off);
        Self::open_with_marked_migrations_and_flush(
            descriptor,
            &MIGRATIONS,
            HARMLESS_MIGRATIONS,
            flush,
        )
    }

    #[cfg(test)]
    fn open_with_migrations(
        descriptor: &StorageDescriptor,
        migrations: &[Migration],
    ) -> Result<Self, RegistryError> {
        // Scratch stores still use fsync; skip the extra drive-cache flush so
        // parallel tests don't saturate the disk on Apple systems.
        let flush = cfg!(any(test, feature = "test-fixtures")).then_some(DriveCacheFlush::Off);
        Self::open_with_marked_migrations_and_flush(descriptor, migrations, &[], flush)
    }

    fn open_with_marked_migrations_and_flush(
        descriptor: &StorageDescriptor,
        migrations: &[Migration],
        harmless: &[HarmlessStep],
        flush: Option<DriveCacheFlush>,
    ) -> Result<Self, RegistryError> {
        let cortexkit_store_types::StorageBackend::Sqlite { path } = &descriptor.backend else {
            return Err(RegistryError::Store(StoreError::UnsupportedBackend(
                descriptor.backend.label().to_string(),
            )));
        };
        let chain_max = migrations.iter().map(|m| m.version).max().unwrap_or(0);
        legacy_sharing::probe(descriptor, path, chain_max)?;
        let db = open_sqlite(descriptor).map_err(RegistryError::Store)?;
        Self::finish_open(descriptor, path, migrations, harmless, chain_max, flush, db)
    }

    fn open_restore_staging(
        descriptor: &StorageDescriptor,
        staging: &Path,
        lease: &cortexkit_store::StoreLease,
    ) -> Result<Self, RegistryError> {
        let path = staging.to_str().ok_or_else(|| {
            RegistryError::Database("restore staging path is not valid UTF-8".into())
        })?;
        let descriptor = StorageDescriptor {
            backend: cortexkit_store_types::StorageBackend::Sqlite { path: path.into() },
            ..descriptor.clone()
        };
        let db = lease
            .open_scratch(staging, Default::default())
            .map_err(RegistryError::Store)?;
        let flush = cfg!(any(test, feature = "test-fixtures")).then_some(DriveCacheFlush::Off);
        Self::finish_open(
            &descriptor,
            path,
            &MIGRATIONS,
            HARMLESS_MIGRATIONS,
            SCHEMA_VERSION,
            flush,
            db,
        )
    }

    fn finish_open(
        descriptor: &StorageDescriptor,
        path: &str,
        migrations: &[Migration],
        harmless: &[HarmlessStep],
        chain_max: u32,
        flush: Option<DriveCacheFlush>,
        db: SqliteStore,
    ) -> Result<Self, RegistryError> {
        if let Some(flush) = flush {
            db.set_drive_cache_flush(flush)
                .map_err(RegistryError::Store)?;
        }
        // Not fenced: claiming the fence writes to the store, and only opening
        // a store must leave its file as it is.
        db.with_conn(|conn| conn.pragma_update(None, "cache_size", -1024))
            .map_err(RegistryError::Store)?;
        // Another writer may have changed the store during the lease handoff.
        legacy_sharing::refuse(
            db.with_conn(|conn| legacy_sharing::is_legacy(conn, chain_max))
                .map_err(RegistryError::Store)?,
        )?;
        // Check under the writer lease, before a migration can create the
        // journal. An empty but previously initialized registry is not new.
        let mut fresh_chain;
        let migrations = if migrations.iter().any(|migration| migration.version == 59)
            && db
                .with_conn(|conn| {
                    conn.query_row(
                "SELECT NOT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='registry_journal')",
                [], |row| row.get::<_, bool>(0),
            )
                })
                .map_err(RegistryError::Store)?
        {
            fresh_chain = migrations.to_vec();
            fresh_chain
                .iter_mut()
                .find(|m| m.version == 59)
                .expect("migration 59")
                .statements = catalog_default_install::fresh_migration();
            &fresh_chain
        } else {
            migrations
        };
        let had_removed_project = db
            .with_conn(project_removed::table_exists)
            .map_err(RegistryError::Store)?;
        let outcome = db
            .migrate_marked(MIGRATION_NAMESPACE, MarkedChain::new(migrations, harmless))
            .map_err(RegistryError::Store)?;
        // A store written by a newer binary may require tables or columns this
        // binary cannot serve. Marked harmless migrations leave `needed` at or
        // below `chain_max`; anything higher, or unmarked, is refused.
        if !outcome.can_serve() {
            return Err(RegistryError::Database(format!(
                "registry store is at schema version {}, ahead of this binary's highest migration {}; \
                 run a binary at or above the store's version",
                outcome.migrated.recorded, outcome.migrated.chain_max
            )));
        }
        // Whenever migration 74 creates `removed_project` (including multi-step
        // upgrades past V74), backfill it from the journal so the projection
        // immediately matches verify() and rebuild().
        if !had_removed_project && chain_max >= 74 {
            db.with_conn_fenced(project_removed::backfill_from_journal)
                .map_err(RegistryError::Store)?;
        }
        if chain_max >= 80
            && db
                .with_conn(hub_leave::needs_join_id)
                .map_err(RegistryError::Store)?
        {
            db.with_conn_fenced(hub_leave::backfill_join_id)
                .map_err(RegistryError::Store)?;
        }
        if chain_max >= 38 {
            db.with_conn(session_lifecycle::observe_registration_clock)
                .map_err(RegistryError::Store)?;
        }
        if chain_max >= 48 {
            db.with_conn(catalog_install_target::migrate_legacy_approvals)
                .map_err(RegistryError::Store)?;
        }
        let replacement = if chain_max >= 76 {
            db.with_conn(computer_replacement::read_replacement)
                .map_err(RegistryError::Store)?
        } else {
            None
        };
        let removal = if chain_max >= 90 {
            db.with_conn(computer_removal::read_removal)
                .map_err(RegistryError::Store)?
        } else {
            None
        };
        let store_folder = std::path::Path::new(path)
            .parent()
            .ok_or_else(|| RegistryError::Database("store has no parent directory".into()))?
            .to_path_buf();
        let damage = store_damage::Damage::default();
        Ok(Self {
            descriptor: Arc::new(descriptor.clone()),
            store_folder,
            reader: Arc::new(read_connection::ReadConnection::open(
                descriptor,
                damage.clone(),
            )?),
            db: Arc::new(store_damage::Database::new(db, damage)),
            ids: Arc::new(binding::IdSource::Random),
            where_notifications: where_notify::WhereNotifications::default(),
            restore_fleet_listener: Arc::default(),
            reconcile_notifications: Default::default(),
            waiting_notifications: agent_waiting::Notifications::default(),
            session_notifications: session_notify::SessionNotifications::default(),
            catalog_notifications: catalog_freshness::Notifications::default(),
            foreign: Arc::default(),
            computer_notices: Arc::new(std::sync::RwLock::new(
                computer_replacement::ComputerNotices {
                    replacement,
                    removal,
                },
            )),
        })
    }

    /// Folder containing this machine's SQLite store and catalog blobs.
    pub fn store_folder(&self) -> &std::path::Path {
        &self.store_folder
    }

    /// Read the journal head. A query never changes this value.
    pub fn generation(&self) -> Result<i64, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT COALESCE(MAX(seq), 0) FROM registry_journal",
                [],
                |row| row.get(0),
            )
        })
    }

    /// Read a resolved path using exact-root, containment, then implicit order.
    pub fn resolve(&self, raw_path: &str) -> Result<ResolveReply, RegistryError> {
        self.resolve_with_binding(raw_path, None)
    }

    /// Resolve and report whether a captured execution binding is still live.
    pub fn resolve_with_binding(
        &self,
        raw_path: &str,
        binding: Option<&ExecutionBinding>,
    ) -> Result<ResolveReply, RegistryError> {
        self.resolve_with_options(raw_path, binding, false)
    }

    /// Resolve managed roots first, optionally including machine-local projects.
    pub fn resolve_with_options(
        &self,
        raw_path: &str,
        binding: Option<&ExecutionBinding>,
        include_unmanaged: bool,
    ) -> Result<ResolveReply, RegistryError> {
        let (path, mut checkouts) = self.resolve_path(raw_path, binding)?;
        self.read_with_checkouts(&mut checkouts, |conn, checkouts| {
            self.resolve_with_options_in(conn, &path, binding, checkouts, include_unmanaged)
        })
    }

    /// Read from disk what resolving `raw_path` needs, before any snapshot.
    pub(crate) fn resolve_path(
        &self,
        raw_path: &str,
        binding: Option<&ExecutionBinding>,
    ) -> Result<(ResolvePath, binding::Checkouts), RegistryError> {
        ResolvePath::read(raw_path, binding)
    }

    pub(crate) fn resolve_in(
        &self,
        conn: &Connection,
        path: &ResolvePath,
        binding: Option<&ExecutionBinding>,
        checkouts: &binding::Checkouts,
    ) -> Result<ResolveReply, RegistryError> {
        self.resolve_walk_in(conn, path, binding, checkouts)
    }

    /// Resolve a persisted project id through one live alias hop, or report it as
    /// gone. This is total over all input strings.
    pub fn resolve_project_id(
        &self,
        project_id: &str,
    ) -> Result<ResolveProjectIdReply, RegistryError> {
        self.resolve_project_id_with_options(project_id, false)
    }

    /// Resolve a persisted project id, optionally distinguishing live local
    /// unmanaged projects, explicitly removed managed projects, and never-seen
    /// IDs so cleanup callers never treat unmanaged or remote IDs as removed.
    pub fn resolve_project_id_with_options(
        &self,
        project_id: &str,
        include_unmanaged: bool,
    ) -> Result<ResolveProjectIdReply, RegistryError> {
        self.read(|conn| {
            let generation = self.generation_from_connection(conn)?;
            if conn
                .query_row(
                    "SELECT 1 FROM project WHERE project_id = ?1",
                    params![project_id],
                    |row| row.get::<_, i64>(0),
                )
                .optional()?
                .is_some()
            {
                return Ok(ResolveProjectIdReply {
                    project_id: project_id.to_string(),
                    via: "current".to_string(),
                    gone: false,
                    generation,
                    unmanaged: None,
                    root: None,
                });
            }

            if let Some(target) = conn
                .query_row(
                    "SELECT project_id FROM project_alias WHERE old_id = ?1",
                    params![project_id],
                    |row| row.get::<_, String>(0),
                )
                .optional()?
            {
                return Ok(ResolveProjectIdReply {
                    project_id: target,
                    via: "alias".to_string(),
                    gone: false,
                    generation,
                    unmanaged: None,
                    root: None,
                });
            }

            if !include_unmanaged {
                return Ok(ResolveProjectIdReply {
                    project_id: project_id.to_string(),
                    via: "gone".to_string(),
                    gone: true,
                    generation,
                    unmanaged: None,
                    root: None,
                });
            }

            if let Some(root) = crate::unmanaged::root_for_id(conn, project_id)? {
                return Ok(ResolveProjectIdReply {
                    project_id: project_id.to_string(),
                    via: "unmanaged".to_string(),
                    gone: false,
                    generation,
                    unmanaged: Some(true),
                    root: Some(root),
                });
            }

            let removed = crate::project_removed::table_exists(conn)?
                && conn
                    .query_row(
                        "SELECT 1 FROM removed_project WHERE project_id = ?1",
                        params![project_id],
                        |row| row.get::<_, i64>(0),
                    )
                    .optional()?
                    .is_some();
            if removed {
                return Ok(ResolveProjectIdReply {
                    project_id: project_id.to_string(),
                    via: "gone".to_string(),
                    gone: true,
                    generation,
                    unmanaged: None,
                    root: None,
                });
            }

            Ok(ResolveProjectIdReply {
                project_id: project_id.to_string(),
                via: "unknown".to_string(),
                gone: false,
                generation,
                unmanaged: None,
                root: None,
            })
        })
    }

    /// Enumerate local projections and remote workspace references without
    /// materializing implicit projects or changing the journal head.
    pub fn enumerate(&self, workspace_id: Option<&str>) -> Result<EnumerateReply, RegistryError> {
        // Root records read each root's checkout; the first pass names them.
        let mut checkouts = binding::Checkouts::default();
        // A known foreign store may not use new local approval evidence until adopted.
        let allow_stable_volume = !self.is_foreign();
        self.read_with_checkouts(&mut checkouts, |conn, checkouts| {
            let workspaces = if let Some(workspace_id) = workspace_id {
                conn.query_row(
                    "SELECT w.workspace_id, w.name, r.root, a.file_id, a.journal_seq, a.volume_uuid FROM workspace w
                     LEFT JOIN workspace_root r ON r.workspace_id=w.workspace_id
                     LEFT JOIN workspace_root_approval a ON a.workspace_id=w.workspace_id AND a.root=r.root
                     WHERE w.workspace_id = ?1",
                    params![workspace_id],
                    |row| Ok(vec![WorkspaceSummary::from_row(row, allow_stable_volume)?]),
                )
                .optional()?
                .unwrap_or_default()
            } else {
                let mut statement = conn.prepare(
                    "SELECT w.workspace_id, w.name, r.root, a.file_id, a.journal_seq, a.volume_uuid FROM workspace w
                     LEFT JOIN workspace_root r ON r.workspace_id=w.workspace_id
                     LEFT JOIN workspace_root_approval a ON a.workspace_id=w.workspace_id AND a.root=r.root
                     ORDER BY w.workspace_id",
                )?;
                let rows = statement
                    .query_map([], |row| WorkspaceSummary::from_row(row, allow_stable_volume))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                rows
            };

            let mut projects = Vec::new();
            if let Some(workspace_id) = workspace_id {
                let mut statement = conn.prepare(
                    "SELECT ref_kind, device_fingerprint, project_id
                     FROM workspace_member
                     WHERE workspace_id = ?1
                     ORDER BY ref_kind, device_fingerprint, project_id",
                )?;
                let members = statement
                    .query_map(params![workspace_id], |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, String>(2)?,
                        ))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                for (ref_kind, device_fingerprint, project_id) in members {
                    projects.push(self.project_view(
                        conn,
                        &project_id,
                        &ref_kind,
                        if ref_kind == "remote" {
                            Some(device_fingerprint)
                        } else {
                            None
                        },
                        checkouts,
                    )?);
                }
            } else {
                let mut statement = conn.prepare(
                    "SELECT project_id, name, implicit FROM project ORDER BY project_id",
                )?;
                let local_projects = statement
                    .query_map([], |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, i64>(2)?,
                        ))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                for (project_id, name, implicit) in local_projects {
                    projects.push(self.project_view_from_parts(
                        conn,
                        project_id,
                        name,
                        implicit != 0,
                        "local".to_string(),
                        None,
                        checkouts,
                    )?);
                }

                let mut statement = conn.prepare(
                    "SELECT device_fingerprint, project_id
                     FROM workspace_member
                     WHERE ref_kind = 'remote'
                     ORDER BY device_fingerprint, project_id",
                )?;
                let remote_projects = statement
                    .query_map([], |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                for (device_fingerprint, project_id) in remote_projects {
                    projects.push(self.project_view_from_parts(
                        conn,
                        project_id.clone(),
                        project_id,
                        false,
                        "remote".to_string(),
                        Some(device_fingerprint),
                        checkouts,
                    )?);
                }
            }

            let revision = root_revision::Snapshot::read(conn)?;
            revision.fill(conn, &mut projects)?;
            Ok(EnumerateReply { workspaces, projects, generation: revision.generation })
        })
    }

    /// Read project journal rows after `after_seq`. Advance a full page to its
    /// last seq, or a partial page to generation, passing skipped identity rows.
    pub fn journal_tail(
        &self,
        after_seq: i64,
        limit: i64,
    ) -> Result<JournalTailReply, RegistryError> {
        let limit = limit.clamp(1, 1_000);
        self.read(|conn| {
            let mut statement = conn.prepare(&format!(
                "SELECT seq, op, payload_json, actor, request_key, created_at, principal
                 FROM registry_journal
                  WHERE seq > ?1 AND op NOT LIKE 'mail.%' AND op NOT IN ({}, '{}', '{}', '{}', 'user.set', 'store.adopt',
                     'log.migrated', 'hub.snapshot', 'hub.local_write', 'member.set_box', 'member.key', 'member.removed', 'member.admitted', '{}', '{}', '{}', '{}', '{}')
                 ORDER BY seq
                 LIMIT ?2",
                agent::change_ops_sql(),
                agent::IDENTITY_MARKER_OP,
                // An agent's catalog pins are agent state, not project history.
                catalog_agent::PIN_OP,
                project_pack::SET_OP,
                workspace_approval::APPROVE,
                workspace_approval::UNAPPROVE,
                workspace_approval::UPDATE_IDENTITY,
                binding::UPDATE_IDENTITY,
                binding::UPGRADE_PLAIN_TO_GIT,
            ))?;
            let entries = statement
                .query_map(params![after_seq, limit], |row| {
                    let op: String = row.get(1)?;
                    let payload: String = row.get(2)?;
                    let payload_json = if op == hub_join::LOCAL_ROOTS {
                        hub_join::public_roots_payload(payload)
                    } else if matches!(op.as_str(), "bind_root" | "attach_root") {
                        binding::public_binding_payload(&op, payload)
                    } else {
                        user_profile::public_journal_payload(payload)
                    };
                    Ok(JournalEntry {
                        seq: row.get(0)?,
                        op,
                        payload_json,
                        actor: row.get(3)?,
                        request_key: row.get(4)?,
                        created_at: row.get(5)?,
                        principal: row.get(6)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(JournalTailReply {
                entries,
                generation: self.generation_from_connection(conn)?,
            })
        })
    }

    /// Canonicalize a mutation path with cortexkit-paths. Mutations require an
    /// existing path and therefore cannot accept the query-side gone fallback.
    pub fn canonical_mutation_root(raw_path: &str) -> Result<String, RegistryError> {
        binding::read_root(raw_path, Self::canonical_mutation_root_now)
            .map_err(|failure| failure.refusal(raw_path))?
    }

    fn canonical_mutation_root_now(raw_path: &str) -> Result<String, RegistryError> {
        let id = ProjectRootId::from_path(raw_path)
            .map_err(|error| RegistryError::Path(error.to_string()))?;
        unicode_path(&id.into_path_buf())
    }

    /// Reduce a query path, canonicalizing its existing prefix while preserving
    /// the caller's spelling of missing tail components, without case folding
    /// those components even on a case-insensitive filesystem. The boolean reports existence.
    pub fn canonical_query_path(path: &Path) -> Result<(String, bool), RegistryError> {
        canonical_query_path(path)
    }

    /// The only projection-write entry point. The journal row is inserted before
    /// the supplied projection closure and both commit atomically.
    pub fn apply_entry<T>(
        &self,
        op: &str,
        payload_json: &str,
        actor: &str,
        request_key: Option<&str>,
        apply_projection: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<T>,
    ) -> Result<(i64, T), RegistryError> {
        self.with_principal("entorhinal").apply_entry(
            op,
            payload_json,
            actor,
            request_key,
            apply_projection,
        )
    }

    fn read<T>(
        &self,
        query: impl FnOnce(&Connection) -> rusqlite::Result<T>,
    ) -> Result<T, RegistryError> {
        self.reader.read(query).map_err(RegistryError::from)
    }

    /// Test seam: from now on run `hook` inside every read snapshot, while
    /// that read holds its reader connection, so a test can park a query or
    /// count reads. `None` removes it. Production code never sets one.
    #[doc(hidden)]
    pub fn set_read_hook(&self, hook: Option<Arc<dyn Fn() + Send + Sync>>) {
        self.reader.set_hook(hook);
    }

    fn generation_from_connection(&self, conn: &Connection) -> rusqlite::Result<i64> {
        journal_generation(conn)
    }

    fn reply_for_project(
        &self,
        conn: &Connection,
        project_id: &str,
        via: &str,
        gone: bool,
        generation: i64,
    ) -> rusqlite::Result<ResolveReply> {
        let context = conn.query_row(
            "SELECT p.name, w.workspace_id, r.root
             FROM project AS p
             LEFT JOIN project_workspace AS pw ON pw.project_id = p.project_id
             LEFT JOIN workspace AS w ON w.workspace_id = pw.workspace_id
             LEFT JOIN workspace_root AS r ON r.workspace_id = w.workspace_id
             WHERE p.project_id = ?1",
            params![project_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            },
        )?;
        Ok(ResolveReply {
            project_id: project_id.to_string(),
            workspace_id: context.1,
            workspace_root: context.2,
            project_name: context.0.into(),
            via: via.to_string(),
            gone,
            generation,
            canonical_root: None,
            worktree_of: None,
            root_fields: None,
            unmanaged: None,
        })
    }

    fn project_view(
        &self,
        conn: &Connection,
        project_id: &str,
        ref_kind: &str,
        device_fingerprint: Option<String>,
        checkouts: &binding::Checkouts,
    ) -> rusqlite::Result<ProjectView> {
        let row = conn
            .query_row(
                "SELECT name, implicit FROM project WHERE project_id = ?1",
                params![project_id],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
            )
            .optional()?;
        match row {
            Some((name, implicit)) => self.project_view_from_parts(
                conn,
                project_id.to_string(),
                name,
                implicit != 0,
                ref_kind.to_string(),
                device_fingerprint,
                checkouts,
            ),
            None => self.project_view_from_parts(
                conn,
                project_id.to_string(),
                project_id.to_string(),
                false,
                ref_kind.to_string(),
                device_fingerprint,
                checkouts,
            ),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn project_view_from_parts(
        &self,
        conn: &Connection,
        project_id: String,
        name: String,
        implicit: bool,
        ref_kind: String,
        device_fingerprint: Option<String>,
        checkouts: &binding::Checkouts,
    ) -> rusqlite::Result<ProjectView> {
        let mut statement = conn.prepare(
            "SELECT canonical_root FROM project_root
             WHERE project_id = ?1 ORDER BY canonical_root",
        )?;
        let roots = statement
            .query_map(params![project_id], |row| row.get(0))?
            .collect::<rusqlite::Result<Vec<String>>>()?;
        // The same placement `resolve` reports, read from the same table, so
        // the two surfaces cannot disagree about where a project lives.
        let workspace_id = conn
            .query_row(
                "SELECT workspace_id FROM project_workspace WHERE project_id = ?1",
                params![project_id],
                |row| row.get::<_, String>(0),
            )
            .optional()?;
        let root_records = binding::root_records(conn, &project_id, checkouts)?;
        let shared_repositories = root_keys::shared_repositories(conn, &project_id, &root_records)?;
        let rootless = rootless::is_rootless(conn, &project_id)?;
        Ok(ProjectView {
            project_id,
            name,
            roots,
            rootless,
            implicit,
            ref_kind,
            device_fingerprint,
            workspace_id,
            last_route_activity_ms: None,
            root_records: Some(root_records),
            shared_repositories,
        })
    }
}

impl JournalWriter<'_> {
    /// Record how the operator confirmed this write. A placement change that
    /// would carry live agents checks it under the writer lock: `Approved`
    /// must match the recomputed summary, and `NoPrompt` refuses any carry.
    pub fn with_confirmation(mut self, confirmation: agent::PlacementConfirmation) -> Self {
        self.confirmation = confirmation;
        self
    }

    /// Append a row and apply its projection atomically under this principal.
    pub fn apply_entry<T>(
        &self,
        op: &str,
        payload_json: &str,
        actor: &str,
        request_key: Option<&str>,
        apply_projection: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<T>,
    ) -> Result<(i64, T), RegistryError> {
        self.with_where_changes(|tx| {
            // With the log on, compare the shared tables before and after
            // this write, inside its own transaction, to record what it
            // changed. Domain writes and this lower-level append both do.
            let before = if log_schema::log_enabled(tx)? {
                Some(shared_entry::SharedState::capture(tx)?)
            } else {
                None
            };
            tx.execute(
                "INSERT INTO registry_journal
                     (op, payload_json, actor, request_key, created_at, principal)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    op,
                    payload_json,
                    actor,
                    request_key,
                    now_unix_millis(),
                    self.principal
                ],
            )?;
            let actual_seq = tx.last_insert_rowid();
            let result = apply_projection(tx)?;
            if let Some(before) = before {
                let after = shared_entry::SharedState::capture(tx)?;
                shared_entry::record_local_entry(
                    tx,
                    op,
                    actual_seq,
                    payload_json,
                    &before,
                    &after,
                    Vec::new(),
                )?;
            }
            Ok((actual_seq, result))
        })
        .map_err(RegistryError::Store)
    }
}

/// A session registration as `agent.register_session` admits it. The caller's
/// role is decided by the module from the resolved capability providers;
/// the store only records it.
#[derive(Debug, Clone)]
pub struct SessionRegistration<'a> {
    pub agent_id: &'a str,
    pub ref_kind: &'a str,
    pub session_ref: &'a str,
    pub harness: &'a str,
    pub session_id: &'a str,
    /// Omission keeps a known root; a new binding stores an unknown root.
    pub project_root: Option<&'a str>,
    /// `orchestrator` or `host`.
    pub registered_by: &'a str,
    /// The required llm-runner module hosting the session. A missing or empty
    /// value refuses `invalid_request` before writing the binding.
    pub runner: Option<&'a str>,
    /// `head` (the default) moves with the agent; `delegated` stays here.
    pub role: Option<&'a str>,
    /// Whether the session's agent can reach the network, when the caller
    /// said. It is appended to the binding's network history only when it
    /// differs from the current value; `None` records nothing.
    pub network: Option<session_network::NetworkStamp<'a>>,
    pub now_ms: i64,
}

/// One row of `session_binding`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SessionBinding {
    #[serde(skip_serializing_if = "session_lifecycle::is_head_role")]
    pub role: String,
    pub agent_id: String,
    pub ref_kind: String,
    #[serde(rename = "ref")]
    pub session_ref: String,
    pub harness: Option<String>,
    pub session_id: Option<String>,
    pub project_root: Option<String>,
    pub registered_by: String,
    pub registered_at_ms: i64,
    #[serde(rename = "heldOn", skip_serializing_if = "Option::is_none")]
    pub held_on: Option<String>,
    /// The llm-runner module hosting the session, when one was recorded.
    /// It is never serialized with the binding: `agent.register_session`
    /// replies with the binding itself, and callers decode that reply
    /// strictly, so it must keep its bytes. A read that reports the runner
    /// adds it to its reply explicitly.
    #[serde(skip)]
    pub runner: Option<String>,
    #[serde(skip)]
    pub registration_revision: i64,
}

impl SessionBinding {
    fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            agent_id: row.get(0)?,
            ref_kind: row.get(1)?,
            session_ref: row.get(2)?,
            harness: row.get(3)?,
            session_id: row.get(4)?,
            project_root: row.get(5)?,
            registered_by: row.get(6)?,
            registered_at_ms: row.get(7)?,
            held_on: row.get(8)?,
            runner: row.get(9)?,
            role: row.get(10)?,
            registration_revision: row.get(11)?,
        })
    }
}

const SESSION_BINDING_COLUMNS: &str =
    "agent_id,ref_kind,ref,harness,session_id,NULLIF(project_root,''),registered_by,registered_at_ms,held_on,runner,role,registration_revision";

fn session_refusal(
    code: &str,
    message: impl Into<String>,
    detail: Option<serde_json::Value>,
) -> agent::AgentMutationError {
    agent::AgentMutationError {
        code: code.into(),
        message: message.into(),
        detail,
    }
}

impl RegistryStore {
    /// Bind a session reference to an agent and to the host session running
    /// it. The binding is machine-local: it is never journaled and never sent
    /// to the identity log.
    ///
    /// Every check reads the same SQLite transaction that writes the binding,
    /// so nothing can change the agent or the bindings between the check and
    /// the write. Refusals, in order: `authority_not_cut_over` (the journal
    /// holds no agent-identity cutover marker yet, so this store does not own
    /// agent identity), `unknown_agent`, `gone` (the agent is retired or
    /// merged), `agent_moving` (an open move fences this registration),
    /// `claim_integrity_failed`, `held_elsewhere` (a cached claim at
    /// epoch 1 or higher belongs to another device), `ref_bound_elsewhere` (the reference already belongs to
    /// another agent, or a re-key's destination is already occupied) and
    /// `session_bound_elsewhere` (the session key already binds another agent
    /// or reference kind; also when the
    /// runner the binding would carry and the session id already bind
    /// another reference).
    /// Registering the same reference again for the same agent moves it to the
    /// new session key and records the new caller role and time. It also
    /// clears the binding's end time and records the required runner. A network
    /// value that differs from the binding's current one is appended to its history; a
    /// value other than `yes`, `no` or `unknown` refuses `invalid_request`
    /// and a full history `network_history_full`, both with nothing written.
    /// A new reference for the same agent, reference kind and host session
    /// re-keys the existing binding and its network history, preserving its
    /// caller role. So does a registration naming the binding's own runner
    /// and session id under a new reference kind and harness for the same
    /// agent: the session moved to a new host kind and kept its id. Omitting the project root keeps a recorded root on either
    /// kind of registration; a new binding without one reads as unknown. A re-registration naming a path that
    /// `project.relocate_root` already replaced for the binding's current folder keeps the relocated folder so
    /// older coordinators cannot overwrite it back.
    /// The session role is independent of the registering capability: omission
    /// stores `head`, `delegated` stays on the origin during a move, and any
    /// other value refuses `invalid_request` before writing. Re-registration
    /// and both kinds of re-key update the session role in place.
    pub fn register_session(
        &self,
        request: &SessionRegistration<'_>,
    ) -> Result<SessionBinding, agent::AgentMutationError> {
        self.register_session_with_claim(request, None)
    }

    pub fn register_session_with_claim(
        &self,
        request: &SessionRegistration<'_>,
        hub: Option<&claim_cache::HubClaimContext<'_>>,
    ) -> Result<SessionBinding, agent::AgentMutationError> {
        self.register_session_checked(request, hub, None)
    }

    pub fn register_session_checked(
        &self,
        request: &SessionRegistration<'_>,
        hub: Option<&claim_cache::HubClaimContext<'_>>,
        expected_registration_revision: Option<i64>,
    ) -> Result<SessionBinding, agent::AgentMutationError> {
        let mut keys = Vec::new();
        let outcome = self.db.with_conn_fenced(|tx| {
            Ok(Self::register_session_in(
                tx,
                request,
                &mut keys,
                hub,
                expected_registration_revision,
            ))
        });
        if matches!(outcome, Ok(Ok(_))) {
            keys.push(SessionChangeKey {
                agent_id: request.agent_id.to_owned(),
                harness: request.harness.to_owned(),
                session_id: request.session_id.to_owned(),
            });
            self.notify_session_changes(keys);
        }
        match outcome {
            Ok(result) => result,
            Err(error) => Err(session_refusal("storage_error", error.to_string(), None)),
        }
    }

    pub(crate) const AGENT_CUTOVER_SQL: &str =
        "SELECT 1 FROM registry_journal WHERE op='agent.cutover' LIMIT 1";

    // A refusal is returned inside `Ok`, which commits the transaction. That
    // is safe only because every check runs before the writes at the end,
    // so a refused registration has written nothing.
    fn register_session_in(
        tx: &Transaction<'_>,
        request: &SessionRegistration<'_>,
        keys: &mut Vec<SessionChangeKey>,
        hub: Option<&claim_cache::HubClaimContext<'_>>,
        expected_registration_revision: Option<i64>,
    ) -> Result<SessionBinding, agent::AgentMutationError> {
        if let Some(fence) = computer_replacement::read_fence(tx)? {
            return Err(fence.refusal().into());
        }
        let runner = session_lifecycle::registration_runner(request.runner)?;
        let role = session_lifecycle::registration_role(request.role)?;
        let cut_over = tx
            .query_row(Self::AGENT_CUTOVER_SQL, [], |_| Ok(()))
            .optional()?
            .is_some();
        if !cut_over {
            return Err(session_refusal(
                "authority_not_cut_over",
                "Fonso identity authority is not cut over",
                None,
            ));
        }
        let row = agent::load_row(tx, request.agent_id)?.ok_or_else(|| {
            session_refusal(
                "unknown_agent",
                format!("unknown Fonso {}", request.agent_id),
                None,
            )
        })?;
        if let Some(gone) = row.gone() {
            return Err(session_refusal("gone", "Fonso is gone", Some(gone)));
        }
        // Remote metadata is never an invitation to revive a conversation,
        // even if the agent's claim or move state has changed since import.
        let remote: Option<String> = tx
            .query_row(
                "SELECT held_on FROM session_binding WHERE held_on IS NOT NULL AND
             ((ref_kind=?1 AND ref=?2) OR (harness=?3 AND session_id=?4)) LIMIT 1",
                params![
                    request.ref_kind,
                    request.session_ref,
                    request.harness,
                    request.session_id
                ],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(machine_id) = remote {
            return Err(session_refusal(
                "session_on_other_machine",
                "session data is held on another machine",
                Some(serde_json::json!({"machine_id": machine_id})),
            ));
        }
        move_store::check_moving_registration(tx, request)?;
        if let Some(hub) = hub {
            claim_cache::check_hub_registration(tx, request.agent_id, hub)?;
        }
        let by_ref = tx
            .query_row(
                &format!("SELECT {SESSION_BINDING_COLUMNS} FROM session_binding WHERE ref_kind=?1 AND ref=?2"),
                params![request.ref_kind, request.session_ref],
                SessionBinding::from_row,
            )
            .optional()?;
        if let Some(bound) = &by_ref {
            if bound.agent_id != request.agent_id {
                return Err(session_refusal(
                    "ref_bound_elsewhere",
                    format!("this reference is bound to Fonso {}", bound.agent_id),
                    Some(serde_json::json!({"agent_id": bound.agent_id})),
                ));
            }
        }
        if let Some(expected) = expected_registration_revision {
            session_registration_revision::require_current(tx, request, role, expected)?;
        }
        let by_session = tx
            .query_row(
                &format!("SELECT {SESSION_BINDING_COLUMNS} FROM session_binding WHERE harness=?1 AND session_id=?2"),
                params![request.harness, request.session_id],
                SessionBinding::from_row,
            )
            .optional()?;
        if let Some(bound) = &by_session {
            if bound.agent_id != request.agent_id || bound.ref_kind != request.ref_kind {
                return Err(session_refusal(
                    "session_bound_elsewhere",
                    format!(
                        "this session already binds reference {}:{} of Fonso {}",
                        bound.ref_kind, bound.session_ref, bound.agent_id
                    ),
                    Some(serde_json::json!({
                        "ref_kind": bound.ref_kind,
                        "ref": bound.session_ref,
                        "agent_id": bound.agent_id,
                    })),
                ));
            }
        }
        let rekey = by_session
            .as_ref()
            .filter(|bound| bound.session_ref != request.session_ref);
        if rekey.is_some() {
            if let Some(bound) = &by_ref {
                return Err(session_refusal(
                    "ref_bound_elsewhere",
                    format!("this reference is bound to Fonso {}", bound.agent_id),
                    Some(serde_json::json!({"agent_id": bound.agent_id})),
                ));
            }
        }
        // A runner owns its session namespace, so one runner and session id
        // name one binding. When a host session moves to a new host kind on
        // the same runner and keeps its id (an OpenCode 1 session reopened
        // under OpenCode 2), the same agent's registration under the new kind
        // and harness takes that binding over in place, with its network
        // history, rather than leaving the session bound under a kind no
        // reader looks up any more.
        let host_change = match (&by_session, &by_ref) {
            (None, None) => {
                match session_lifecycle::runner_session_owner(tx, runner, request.session_id)? {
                    Some((kind, session_ref, agent_id))
                        if agent_id == request.agent_id && kind != request.ref_kind =>
                    {
                        // Never revive a session whose data another machine holds.
                        let held_on: Option<String> = tx.query_row(
                            "SELECT held_on FROM session_binding WHERE ref_kind=?1 AND ref=?2",
                            params![kind, session_ref],
                            |r| r.get(0),
                        )?;
                        if let Some(machine_id) = held_on {
                            return Err(session_refusal(
                                "session_on_other_machine",
                                "session data is held on another machine",
                                Some(serde_json::json!({"machine_id": machine_id})),
                            ));
                        }
                        Some((kind, session_ref))
                    }
                    _ => None,
                }
            }
            _ => None,
        };
        let (previous_kind, previous_ref) = match (&host_change, rekey) {
            (Some((kind, session_ref)), _) => (kind.as_str(), session_ref.as_str()),
            (None, Some(bound)) => (request.ref_kind, bound.session_ref.as_str()),
            (None, None) => (request.ref_kind, request.session_ref),
        };
        if let Some((ref_kind, session_ref, agent_id)) =
            session_lifecycle::runner_session_owner(tx, runner, request.session_id)?
        {
            if ref_kind != previous_kind || session_ref != previous_ref {
                return Err(session_refusal(
                    "session_bound_elsewhere",
                    format!(
                        "this session already binds reference {ref_kind}:{session_ref} of Fonso {agent_id}"
                    ),
                    Some(serde_json::json!({
                        "ref_kind": ref_kind,
                        "ref": session_ref,
                        "agent_id": agent_id,
                    })),
                ));
            }
        }
        // The network checks run with the others, before the insert, so a
        // refused value or a full history leaves the binding untouched.
        let network_plan = match request.network {
            Some(stamp) => Some(session_network::plan_network(
                tx,
                previous_kind,
                previous_ref,
                stamp.network,
            )?),
            None => None,
        };
        // A coordinator that has not yet refreshed after `project.relocate_root`
        // may re-register the same session carrying its old folder. Keep the
        // relocated folder instead of reverting `session_binding.project_root`.
        let existing_root: Option<String> = tx
            .query_row(
                "SELECT project_root FROM session_binding WHERE ref_kind=?1 AND ref=?2",
                params![previous_kind, previous_ref],
                |row| row.get(0),
            )
            .optional()?;
        let project_root = match (existing_root.as_deref(), request.project_root) {
            (Some(current), Some(incoming))
                if relocate_root::is_replaced_predecessor(tx, current, incoming)? =>
            {
                None
            }
            (_, incoming) => incoming,
        };
        if let Some(key) = session_notify::key_for_ref(tx, previous_kind, previous_ref)? {
            keys.push(key);
        }
        // The existing foreign key is immediate. Defer it until commit so both
        // keys can be updated without deleting the binding or its history.
        // Roll back all writes on error, since refusals are returned as values
        // to the caller's transaction rather than causing it to roll back.
        tx.execute_batch("SAVEPOINT session_registration")?;
        let written = (|| -> Result<SessionBinding, agent::AgentMutationError> {
            if let Some((kind, session_ref)) = &host_change {
                tx.execute_batch("PRAGMA defer_foreign_keys=ON")?;
                tx.execute(
                    "UPDATE session_binding SET ref_kind=?1, ref=?2, harness=?3 WHERE ref_kind=?4 AND ref=?5",
                    params![request.ref_kind, request.session_ref, request.harness, kind, session_ref],
                )?;
                tx.execute(
                    "UPDATE session_network SET ref_kind=?1, ref=?2 WHERE ref_kind=?3 AND ref=?4",
                    params![request.ref_kind, request.session_ref, kind, session_ref],
                )?;
            }
            if let Some(bound) = rekey {
                tx.execute_batch("PRAGMA defer_foreign_keys=ON")?;
                tx.execute(
                    "UPDATE session_binding SET ref=?1 WHERE ref_kind=?2 AND ref=?3",
                    params![request.session_ref, request.ref_kind, bound.session_ref],
                )?;
                tx.execute(
                    "UPDATE session_network SET ref=?1 WHERE ref_kind=?2 AND ref=?3",
                    params![request.session_ref, request.ref_kind, bound.session_ref],
                )?;
            }
            let carried_by: Option<String> = match &host_change {
                Some(_) => tx
                    .query_row(
                        "SELECT registered_by FROM session_binding WHERE ref_kind=?1 AND ref=?2",
                        params![request.ref_kind, request.session_ref],
                        |row| row.get(0),
                    )
                    .optional()?,
                None => None,
            };
            let registered_by = carried_by.as_deref().unwrap_or_else(|| {
                rekey.map_or(request.registered_by, |bound| bound.registered_by.as_str())
            });
            // A registration means the session is live, so it clears any end
            // time an earlier run of the same reference left behind.
            let revision = session_lifecycle::next_registration_revision(tx)?;
            tx.execute(
                "INSERT INTO session_binding(agent_id,ref_kind,ref,harness,session_id,project_root,registered_by,registered_at_ms,runner,ended_at_ms,role,registration_revision)
             VALUES(?1,?2,?3,?4,?5,COALESCE(?6,''),?7,?8,?9,NULL,?10,?11)
             ON CONFLICT(ref_kind,ref) DO UPDATE SET harness=excluded.harness, registered_here=1,
                  session_id=excluded.session_id,
                  project_root=COALESCE(?6, session_binding.project_root),
                 registered_by=excluded.registered_by, registered_at_ms=excluded.registered_at_ms,
                  runner=excluded.runner, ended_at_ms=NULL, role=excluded.role,
                  registration_revision=excluded.registration_revision",
                params![
                    request.agent_id,
                    request.ref_kind,
                    request.session_ref,
                    request.harness,
                    request.session_id,
                    project_root,
                    registered_by,
                    request.now_ms,
                    runner,
                     role,
                     revision,
                ],
            )?;
            // After the binding exists, because each history row references it.
            if let (Some(stamp), Some(plan)) = (request.network, network_plan) {
                session_network::apply_network_plan(
                    tx,
                    request.ref_kind,
                    request.session_ref,
                    stamp.network,
                    plan,
                    stamp.clock,
                )?;
            }
            Ok(tx.query_row(
                &format!("SELECT {SESSION_BINDING_COLUMNS} FROM session_binding WHERE ref_kind=?1 AND ref=?2"),
                params![request.ref_kind, request.session_ref],
                SessionBinding::from_row,
            )?)
        })();
        if written.is_err() {
            tx.execute_batch("ROLLBACK TO session_registration")?;
        }
        tx.execute_batch("RELEASE session_registration")?;
        written
    }

    /// The binding a host session key selects, if any. Reads never wait for a
    /// writer.
    pub fn session_binding_for(
        &self,
        harness: &str,
        session_id: &str,
    ) -> Result<Option<SessionBinding>, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                &format!("SELECT {SESSION_BINDING_COLUMNS} FROM session_binding WHERE harness=?1 AND session_id=?2"),
                params![harness, session_id],
                SessionBinding::from_row,
            )
            .optional()
        })
    }

    /// The binding of each session reference, in the order given, read in one
    /// snapshot. `None` marks a reference that was never registered.
    pub fn session_bindings_for_refs(
        &self,
        refs: &[(&str, &str)],
    ) -> Result<Vec<Option<SessionBinding>>, RegistryError> {
        self.read(|conn| {
            let mut statement = conn.prepare(&format!(
                "SELECT {SESSION_BINDING_COLUMNS} FROM session_binding WHERE ref_kind=?1 AND ref=?2"
            ))?;
            refs.iter()
                .map(|(ref_kind, session_ref)| {
                    statement
                        .query_row(params![ref_kind, session_ref], SessionBinding::from_row)
                        .optional()
                })
                .collect()
        })
    }
}

/// A domain failure that can be mapped to a module error without importing subc.
/// `detail` carries structured data for refusals that need it (for example
/// which agent holds a name a placement change would carry into a workspace).
#[derive(Debug)]
pub enum RegistryError {
    Store(StoreError),
    Database(String),
    Path(String),
    Domain {
        code: String,
        message: String,
        detail: Option<serde_json::Value>,
    },
}

impl fmt::Display for RegistryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Store(error) => write!(f, "{error}"),
            Self::Database(error) => write!(f, "database: {error}"),
            Self::Path(error) => write!(f, "path: {error}"),
            Self::Domain { code, message, .. } => write!(f, "{code}: {message}"),
        }
    }
}

impl RegistryError {
    /// True when the store could not be opened because another process still
    /// holds its single-writer lease. The lease is a kernel advisory lock
    /// released the instant the holder exits, so at startup this means the
    /// previous instance of this module has not finished exiting yet — a
    /// condition that clears by itself — and never a store defect.
    pub fn is_lease_held(&self) -> bool {
        matches!(
            self,
            Self::Store(StoreError::Lease(cortexkit_lease::LeaseError::Held { .. }))
        )
    }
}

impl std::error::Error for RegistryError {}

impl From<rusqlite::Error> for RegistryError {
    fn from(error: rusqlite::Error) -> Self {
        if cortexkit_store::sqlite_error_is_damaged(&error) {
            Self::Store(StoreError::Damaged(error.to_string()))
        } else {
            Self::Database(error.to_string())
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolveReply {
    pub project_id: String,
    pub workspace_id: Option<String>,
    /// The workspace's root directory as the operator set it, or null when the
    /// project has no workspace or its workspace has no root. Never derived
    /// from member paths: absent means "no root", not "unknown".
    pub workspace_root: Option<String>,
    pub project_name: Option<String>,
    pub via: String,
    pub gone: bool,
    pub generation: i64,
    pub canonical_root: Option<String>,
    /// The registered checkout whose current binding identifies this worktree.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worktree_of: Option<String>,
    /// Present except for worktree fallback replies;
    /// see [`RootFields`]. A main checkout's approval does not approve its worktrees.
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    pub root_fields: Option<RootFields>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unmanaged: Option<bool>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolveProjectIdReply {
    pub project_id: String,
    pub via: String,
    pub gone: bool,
    pub generation: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unmanaged: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub root: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceSummary {
    pub workspace_id: String,
    pub name: String,
    /// Same meaning as `ResolveReply::workspace_root`.
    pub root: Option<String>,
    /// The root folder's file-system identity, read at request time; see
    /// [`file_id`]. Omitted when there is no root or it cannot be read.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file_id: Option<String>,
    /// Local approval for the folder's current file identity. Omitted without a root.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub approval: Option<Approval>,
}

impl WorkspaceSummary {
    fn from_row(row: &rusqlite::Row<'_>, allow_stable_volume: bool) -> rusqlite::Result<Self> {
        let root: Option<String> = row.get(2)?;
        let approved_file: Option<String> = row.get(3)?;
        let journal_seq: Option<i64> = row.get(4)?;
        let approved_volume: Option<String> = if allow_stable_volume {
            row.get(5)?
        } else {
            None
        };
        let current = root
            .as_deref()
            .and_then(workspace_approval::FolderIdentity::read);
        let approval =
            root.as_ref().map(|_| {
                workspace_approval::approval(journal_seq.filter(|_| {
                    current.as_ref().zip(approved_file.as_deref()).is_some_and(
                        |(current, stored)| current.matches(stored, approved_volume.as_deref()),
                    )
                }))
            });
        Ok(Self {
            workspace_id: row.get(0)?,
            name: row.get(1)?,
            root,
            file_id: current.map(|identity| identity.file_id),
            approval,
        })
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectView {
    pub project_id: String,
    pub name: String,
    pub roots: Vec<String>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub rootless: bool,
    pub implicit: bool,
    pub ref_kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub device_fingerprint: Option<String>,
    /// Workspace this project is placed in; absent when unplaced. Additive for
    /// consumers joining projects onto workspace rosters (prefrontal's peer
    /// roster) so membership costs no second per-workspace call.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_route_activity_ms: Option<i64>,
    /// One record per root, in the same order as `roots`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub root_records: Option<Vec<RootRecord>>,
    /// Shared GitHub `owner/repo` keys (`project_root_key` with `kind = 'remote'`,
    /// lowercase) reported by another computer and not covered by a local
    /// checkout. Always present (`[]` when none); absent only on older builds.
    pub shared_repositories: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EnumerateReply {
    pub workspaces: Vec<WorkspaceSummary>,
    pub projects: Vec<ProjectView>,
    pub generation: i64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct JournalEntry {
    pub seq: i64,
    pub op: String,
    pub payload_json: String,
    pub actor: String,
    pub request_key: Option<String>,
    pub created_at: i64,
    /// The principal recorded with this row; NULL for rows written before the
    /// column existed. Not serialised, so `journal_tail` replies keep the shape
    /// their existing consumers decode.
    #[serde(skip)]
    pub principal: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct JournalTailReply {
    pub entries: Vec<JournalEntry>,
    pub generation: i64,
}

/// Derive the reserved offline implicit id from the canonical UTF-8 path bytes.
pub fn implicit_project_id(canonical_path: &str) -> String {
    let mut hasher = Hasher::new();
    hasher.update(canonical_path.as_bytes());
    let digest = hasher.finalize();
    format!("pj-implicit1-{}", hex_prefix(digest.as_bytes()))
}

fn hex_prefix(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(16);
    for byte in bytes.iter().take(8) {
        output.push(HEX[(byte >> 4) as usize] as char);
        output.push(HEX[(byte & 0x0f) as usize] as char);
    }
    output
}

/// What resolving one path needs from the filesystem, read before the read
/// snapshot so no reader closure canonicalizes, stats or opens a file.
pub(crate) struct ResolvePath {
    pub(crate) canonical_path: String,
    pub(crate) path_exists: bool,
    /// The query folder and each of its ancestors, nearest first.
    ancestors: Vec<Ancestor>,
}

struct Ancestor {
    path: PathBuf,
    /// Whether the folder has a `.git` entry, and if so whether it is a file
    /// (a worktree's pointer). Read up to the nearest folder that has one:
    /// the ancestor walk and the worktree fallback both stop there.
    git: Option<bool>,
}

impl ResolvePath {
    /// Canonicalize the query, then read its ancestors' `.git` entries,
    /// the nearest checkout's identity token
    /// (`.git/cortexkit-root-incarnation`, which ties a folder to its
    /// registered root) and git remotes, and the identity token of the root an
    /// execution binding names.
    fn read(
        raw_path: &str,
        binding: Option<&ExecutionBinding>,
    ) -> Result<(Self, binding::Checkouts), RegistryError> {
        let path = binding::read_root(raw_path, Self::read_path)
            .map_err(|failure| failure.refusal(raw_path))??;
        let mut checkouts = binding::Checkouts::default();
        if let Some(checkout) = path
            .ancestors
            .iter()
            .find(|ancestor| ancestor.git.is_some())
        {
            checkouts.probe(&checkout.path.to_string_lossy());
        }
        if let Some(binding) = binding {
            checkouts.probe(&binding.root);
        }
        Ok((path, checkouts))
    }

    fn read_path(raw_path: &str) -> Result<Self, RegistryError> {
        let (canonical_path, path_exists) = canonical_query_path_now(Path::new(raw_path))?;
        let mut ancestors = Vec::new();
        let mut found_checkout = false;
        for dir in Path::new(&canonical_path).ancestors() {
            let git = if found_checkout {
                None
            } else {
                let dot_git = dir.join(".git");
                std::fs::symlink_metadata(&dot_git)
                    .is_ok()
                    .then(|| dot_git.is_file())
            };
            if git.is_some() {
                found_checkout = true;
            }
            ancestors.push(Ancestor {
                path: dir.to_path_buf(),
                git,
            });
        }
        Ok(Self {
            canonical_path,
            path_exists,
            ancestors,
        })
    }

    /// The query's ancestors, nearest first, with whether each has a `.git`
    /// entry that is a file. `None` past the nearest checkout.
    pub(crate) fn ancestors(&self) -> impl Iterator<Item = (&Path, Option<bool>)> {
        self.ancestors
            .iter()
            .map(|ancestor| (ancestor.path.as_path(), ancestor.git))
    }

    /// The nearest folder at or above the query that has a `.git` entry.
    pub(crate) fn nearest_checkout(&self) -> Option<&Path> {
        self.ancestors
            .iter()
            .find(|ancestor| ancestor.git.is_some())
            .map(|ancestor| ancestor.path.as_path())
    }
}

fn canonical_query_path(path: &Path) -> Result<(String, bool), RegistryError> {
    let owned = path.to_path_buf();
    let display = path.to_string_lossy();
    binding::read_root(&display, move |_| canonical_query_path_now(&owned))
        .map_err(|failure| failure.refusal(&display))?
}

fn canonical_query_path_now(path: &Path) -> Result<(String, bool), RegistryError> {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|error| RegistryError::Path(error.to_string()))?
            .join(path)
    };
    #[cfg(windows)]
    let absolute = if matches!(absolute.components().next(), Some(Component::Prefix(prefix)) if prefix.kind().is_verbatim())
    {
        // Verbatim Windows paths bypass the system's lexical normalization.
        // Keep accepting them with the same spelling rules as drive paths.
        lexical_path(&absolute)
    } else {
        absolute
    };

    // Let the filesystem traverse existing parent components: `link/..`
    // names the parent of the link target, not the parent of the link.
    let mut prefix = absolute.components();
    let mut suffix = Vec::new();
    loop {
        if prefix
            .as_path()
            .try_exists()
            .map_err(|error| RegistryError::Path(error.to_string()))?
        {
            let mut canonical = ProjectRootId::from_path(prefix.as_path())
                .map_err(|error| RegistryError::Path(error.to_string()))?
                .into_path_buf();
            for component in suffix.iter().rev().copied() {
                push_lexical_component(&mut canonical, component);
            }
            return Ok((unicode_path(&canonical)?, suffix.is_empty()));
        }
        match prefix.next_back() {
            Some(component @ (Component::Normal(_) | Component::ParentDir | Component::CurDir)) => {
                suffix.push(component);
            }
            _ => break,
        }
    }

    // A drive or share may itself be missing; keep its lexical spelling.
    Ok((unicode_path(&lexical_path(&absolute))?, false))
}

fn lexical_path(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        push_lexical_component(&mut normalized, component);
    }
    normalized
}

fn push_lexical_component(path: &mut PathBuf, component: Component<'_>) {
    match component {
        Component::Prefix(prefix) => path.push(prefix.as_os_str()),
        Component::RootDir => path.push(Path::new(std::path::MAIN_SEPARATOR_STR)),
        Component::CurDir => {}
        Component::ParentDir => {
            let _ = path.pop();
        }
        Component::Normal(value) => path.push(value),
    }
}

fn unicode_path(path: &Path) -> Result<String, RegistryError> {
    path.to_str()
        .map(str::to_owned)
        .ok_or_else(|| RegistryError::Path(format!("path_not_unicode: {}", path.display())))
}

pub fn path_prefix_or_equal(parent: &Path, query: &Path) -> bool {
    let mut parent_components = parent.components();
    let mut query_components = query.components();
    loop {
        match parent_components.next() {
            Some(parent_component) => {
                if Some(parent_component) != query_components.next() {
                    return false;
                }
            }
            None => return true,
        }
    }
}

#[cfg(all(test, windows))]
// Windows exposes directory volume identity only through its handle-based FFI.
#[allow(unsafe_code)]
fn device_id(path: &Path) -> Option<u64> {
    use std::os::windows::{fs::OpenOptionsExt, io::AsRawHandle};
    use windows_sys::Win32::Storage::FileSystem::{
        GetFileInformationByHandle, BY_HANDLE_FILE_INFORMATION, FILE_FLAG_BACKUP_SEMANTICS,
    };
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(path)
        .ok()?;
    let mut information: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
    // The owned file keeps the directory handle valid for this metadata read.
    let succeeded = unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut information) };
    (succeeded != 0).then_some(u64::from(information.dwVolumeSerialNumber))
}

/// The file-system identity of a folder as an opaque string, for callers that
/// must notice when a path has been pointed at a different folder (a workspace
/// root or plain folder has no checkout token to show that). The format is the
/// one `cortexkit-project-identity`'s `file_id_unix`/`file_id_windows` build:
/// `unix:<dev>:<ino>` or `windows:<volumeSerial>:<fileIndex>`, decimal. Callers
/// compare it only for equality. `None` when the folder cannot be read.
#[cfg(unix)]
pub fn file_id(path: &Path) -> Option<String> {
    let metadata = std::fs::metadata(path).ok()?;
    Some(unix_file_id(&metadata))
}

#[cfg(unix)]
fn unix_file_id(metadata: &std::fs::Metadata) -> String {
    use std::os::unix::fs::MetadataExt;
    format!("unix:{}:{}", metadata.dev(), metadata.ino())
}

#[cfg(windows)]
// Windows exposes a directory's volume and file index only through its handle-based FFI.
#[allow(unsafe_code)]
pub fn file_id(path: &Path) -> Option<String> {
    use std::os::windows::{fs::OpenOptionsExt, io::AsRawHandle};
    use windows_sys::Win32::Storage::FileSystem::{
        GetFileInformationByHandle, BY_HANDLE_FILE_INFORMATION, FILE_FLAG_BACKUP_SEMANTICS,
    };
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(path)
        .ok()?;
    let mut information: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
    // The owned file keeps the directory handle valid for this metadata read.
    let succeeded = unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut information) };
    if succeeded == 0 {
        return None;
    }
    let index =
        (u64::from(information.nFileIndexHigh) << 32) | u64::from(information.nFileIndexLow);
    Some(format!(
        "windows:{}:{index}",
        information.dwVolumeSerialNumber
    ))
}

#[cfg(not(any(unix, windows)))]
pub fn file_id(_path: &Path) -> Option<String> {
    None
}

/// Stamp the project root records in a served `enumerate` reply with their file
/// identities. Workspace roots already carry the identity used to check approval.
pub fn fill_file_ids(reply: &mut EnumerateReply) {
    for project in &mut reply.projects {
        for record in project.root_records.iter_mut().flatten() {
            record.file_id = binding::root_file_id(&record.root).ok().flatten();
        }
    }
}

pub(crate) fn now_unix_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
#[path = "../tests/support/scratch_cleanup.rs"]
pub(crate) mod scratch_cleanup;

#[cfg(test)]
mod tests {
    include!("catalog_tests.rs");
    mod store_origin_tests {
        include!("store_origin_tests.rs");
    }
    use super::*;
    use std::{
        fs,
        sync::atomic::{AtomicU64, Ordering},
    };

    static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

    struct TestStore {
        root: PathBuf,
        store: RegistryStore,
        _cleanup: crate::scratch_cleanup::ScratchCleanup,
    }

    impl TestStore {
        fn new(label: &str) -> Self {
            let root = std::env::temp_dir().join(format!(
                "ck-entorhinal-{label}-{}-{}",
                std::process::id(),
                TEST_COUNTER.fetch_add(1, Ordering::Relaxed)
            ));
            let descriptor = StorageDescriptor {
                module_id: format!("projects-test-{}", TEST_COUNTER.load(Ordering::Relaxed)),
                storage_namespace: "test".to_string(),
                isolation: cortexkit_store::Isolation::Module,
                backend: cortexkit_store::StorageBackend::Sqlite {
                    path: root.join("store.db").to_string_lossy().into_owned(),
                },
            };
            let store = RegistryStore::open(&descriptor).expect("open test store");
            Self {
                _cleanup: crate::scratch_cleanup::ScratchCleanup(root.clone()),
                root,
                store,
            }
        }
    }

    fn add_project(store: &RegistryStore, id: &str, root: Option<&Path>, parent: Option<&Path>) {
        store
            .apply_entry("test_register", "{}", "test", None, |tx| {
                tx.execute(
                    "INSERT INTO project (project_id, name, implicit, created_at, updated_at)
                     VALUES (?1, ?2, 0, 0, 0)",
                    params![id, id],
                )?;
                if let Some(root) = root {
                    tx.execute(
                        "INSERT INTO project_root (canonical_root, project_id, added_at)
                         VALUES (?1, ?2, 0)",
                        params![ProjectRootId::from_path(root).unwrap().to_string(), id],
                    )?;
                }
                if let Some(parent) = parent {
                    tx.execute(
                        "INSERT INTO derived_root_parent (canonical_parent, project_id)
                         VALUES (?1, ?2)",
                        params![ProjectRootId::from_path(parent).unwrap().to_string(), id],
                    )?;
                }
                Ok(())
            })
            .expect("insert test project");
    }

    fn legacy_descriptor(scratch: &TestStore, file: &str) -> StorageDescriptor {
        StorageDescriptor {
            module_id: "session-migration-test".into(),
            storage_namespace: "test".into(),
            isolation: cortexkit_store::Isolation::Module,
            backend: cortexkit_store::StorageBackend::Sqlite {
                path: scratch.root.join(file).to_string_lossy().into_owned(),
            },
        }
    }

    #[test]
    fn opened_store_sqlite_has_the_wal_reset_fix() {
        let scratch = TestStore::new("sqlite-version");
        let version: String = scratch
            .store
            .db
            .with_conn(|conn| conn.query_row("SELECT sqlite_version()", [], |r| r.get(0)))
            .unwrap();
        let parts: Vec<u32> = version
            .split('.')
            .map(|part| part.parse().unwrap())
            .collect();
        assert!(
            parts.as_slice() >= &[3, 51, 3],
            "SQLite {version} is older than the WAL-reset fix in 3.51.3"
        );
    }

    #[test]
    fn hub_join_preview_opens_the_vacuum_copy_with_its_source_owner() {
        let scratch = TestStore::new("hub-join-owner");
        let descriptor = legacy_descriptor(&scratch, "source.db");
        let source = RegistryStore::open(&descriptor).unwrap();
        let dir = scratch.root.join("hub-join-op");
        fs::create_dir(&dir).unwrap();

        let preview = source.open_hub_join_preview(&dir.join("store.db")).unwrap();
        let owner: (String, String) = preview
            .db
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT module_id, storage_namespace FROM cortexkit_owner WHERE id = 1",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
            })
            .unwrap();
        assert_eq!(owner, (descriptor.module_id, descriptor.storage_namespace));
    }

    #[cfg(target_vendor = "apple")]
    #[test]
    fn hub_join_preview_disables_drive_cache_flush_on_its_writer_only() {
        fn flush_pragmas(store: &RegistryStore) -> (i64, i64) {
            store
                .db
                .with_conn(|conn| {
                    Ok((
                        conn.pragma_query_value(None, "fullfsync", |r| r.get(0))?,
                        conn.pragma_query_value(None, "checkpoint_fullfsync", |r| r.get(0))?,
                    ))
                })
                .unwrap()
        }

        let scratch = TestStore::new("hub-join-flush");
        let descriptor = legacy_descriptor(&scratch, "source.db");
        let source = RegistryStore::open_with_marked_migrations_and_flush(
            &descriptor,
            &MIGRATIONS,
            HARMLESS_MIGRATIONS,
            None,
        )
        .unwrap();
        let dir = scratch.root.join("hub-join-op");
        fs::create_dir(&dir).unwrap();

        let preview = source.open_hub_join_preview(&dir.join("store.db")).unwrap();
        assert_eq!(flush_pragmas(&source), (1, 1));
        assert_eq!(flush_pragmas(&preview), (0, 0));
    }

    #[test]
    fn catalog_freshness_migration_is_additive_and_survives_reopen() {
        let scratch = TestStore::new("catalog-freshness-upgrade");
        let descriptor = legacy_descriptor(&scratch, "freshness.db");
        let before_freshness = &MIGRATIONS[..19];
        let old = RegistryStore::open_with_migrations(&descriptor, before_freshness).unwrap();
        drop(old);
        let store = RegistryStore::open(&descriptor).unwrap();
        store
            .db
            .with_conn_fenced(|tx| {
                tx.execute(
                    "INSERT INTO catalog_status_confirmation VALUES('@example/flow','1.0.0',123)",
                    [],
                )?;
                tx.execute(
                    "INSERT INTO catalog_fast_lane VALUES('@example/flow','1.0.0',100,NULL)",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        drop(store);
        let store = RegistryStore::open(&descriptor).unwrap();
        let confirmed: i64 = store
            .read(|conn| {
                conn.query_row(
                    "SELECT last_confirmed_ms FROM catalog_status_confirmation",
                    [],
                    |r| r.get(0),
                )
            })
            .unwrap();
        assert_eq!(confirmed, 123);
        store.catalog_advance_freshness(900_123).unwrap();
        assert_eq!(
            store
                .read(|conn| conn.query_row(
                    "SELECT stale_since_ms FROM catalog_fast_lane",
                    [],
                    |r| r.get::<_, Option<i64>>(0)
                ))
                .unwrap(),
            Some(900_123)
        );
        assert!(store.verify().unwrap().ok);
        drop(store);
        let error = RegistryStore::open_with_migrations(&descriptor, before_freshness).unwrap_err();
        assert!(error.to_string().contains(&format!(
            "schema version {}",
            MIGRATIONS.last().unwrap().version
        )));
    }

    fn catalog_upgrade_preserving_agent_rows(descriptor: &StorageDescriptor) -> RegistryStore {
        // Keep the historical agent rows available for these assertions. The
        // live readers and approval conversion still need the current schema.
        let mut migrations = MIGRATIONS.to_vec();
        migrations
            .iter_mut()
            .find(|migration| migration.statements == catalog_cutover::V51_RETIRE_AGENT_PINS)
            .unwrap()
            .statements = "SELECT 1;";
        RegistryStore::open_with_migrations(descriptor, &migrations).unwrap()
    }

    #[test]
    fn catalog_install_target_upgrades_v40_and_preserves_agent_plans() {
        use crate::catalog_agent::{tests, CatalogSpec, CatalogTarget};
        let scratch = TestStore::new("catalog-install-target-upgrade");
        let descriptor = legacy_descriptor(&scratch, "before-computer-pins.db");
        let old = RegistryStore::open_with_migrations(&descriptor, &MIGRATIONS[..40]).unwrap();
        let agent = tests::agent(&old);
        let prior_plan = old
            .catalog_create_plan(
                "agent-plan",
                &agent,
                CatalogTarget::Agent(agent.clone()),
                "install",
                CatalogSpec {
                    package: "@example/skill-test".into(),
                    range: "*".into(),
                },
                100,
            )
            .unwrap();
        let prior_detail = crate::catalog_agent::PreparedPlan {
            packages: vec![],
            moves: serde_json::json!({"fixture":true}),
            connect_ref: None,
            persona_review: None,
            checks: vec![],
        };
        old.catalog_save_prepared("agent-plan", &agent, &prior_detail)
            .unwrap();
        old.db.with_conn_fenced(|tx| {
            tx.execute("INSERT INTO catalog_generation(generation_id,agent_id,plan_id,state,closure,pin_digest,created_at_ms,activated_at_ms,installed_by,card_id)
                VALUES('agent-generation',?1,'agent-plan','active','[]','old',100,110,'agent_request','old-card')", [&agent])?;
            Ok(())
        }).unwrap();
        let prior = old.catalog_generation("agent-generation", &agent).unwrap();
        drop(old);
        let upgraded = catalog_upgrade_preserving_agent_rows(&descriptor);
        assert_eq!(
            upgraded.catalog_plan("agent-plan", &agent).unwrap(),
            prior_plan
        );
        assert_eq!(
            upgraded.catalog_prepared("agent-plan", &agent).unwrap(),
            prior_detail
        );
        assert_eq!(
            upgraded
                .catalog_create_plan(
                    "remove-plan",
                    &agent,
                    CatalogTarget::Agent(agent.clone()),
                    "remove",
                    CatalogSpec {
                        package: "@example/skill-test".into(),
                        range: "*".into()
                    },
                    200,
                )
                .unwrap()
                .operation,
            "remove"
        );
        assert_eq!(
            upgraded
                .catalog_generation("agent-generation", &agent)
                .unwrap(),
            prior
        );
        assert!(upgraded.catalog_install_generations().unwrap().is_empty());
        assert_eq!(upgraded.catalog_install_revision().unwrap(), 0);
        assert_eq!(
            upgraded.catalog_install_selection().unwrap(),
            Default::default()
        );
        assert!(upgraded.verify().unwrap().ok);
    }

    #[test]
    fn catalog_card_proof_migration_preserves_pre_proof_plan_and_generation() {
        use crate::catalog_agent::{tests, CatalogPin, CatalogSpec, CatalogTarget};
        use serde_json::json;

        let scratch = TestStore::new("catalog-card-proof-upgrade");
        let descriptor = legacy_descriptor(&scratch, "before-card-proof.db");
        let old = RegistryStore::open_with_migrations(&descriptor, &MIGRATIONS[..39]).unwrap();
        let agent = tests::agent(&old);
        let name = "@example/skill";
        let pin = tests::pin(name, "1.0.0", true);
        let plan = old
            .catalog_create_plan(
                "old-plan",
                &agent,
                CatalogTarget::Agent(agent.clone()),
                "install",
                CatalogSpec {
                    package: name.into(),
                    range: "^1".into(),
                },
                100,
            )
            .unwrap();
        old.db.with_conn_fenced(|tx| {
            let prepared = json!({
                "packages":[], "moves":{},
                "checks":[{"module_id":"prefrontal","kinds":["skill"],"card_section":"Review skill"}]
            });
            tx.execute("INSERT INTO catalog_prepared VALUES(?1,?2)", params![plan.plan_id, prepared.to_string()])?;
            tx.execute(
                "INSERT INTO catalog_generation(generation_id,agent_id,plan_id,state,closure,pin_digest,created_at_ms)
                 VALUES('old-generation',?1,?2,'ready',?3,?4,200)",
                params![agent, plan.plan_id, json!([pin]).to_string(), catalog_agent::pin_digest(std::slice::from_ref(&pin))?],
            )?;
            Ok(())
        }).unwrap();
        drop(old);

        let upgraded = catalog_upgrade_preserving_agent_rows(&descriptor);
        let detail = upgraded.catalog_prepared(&plan.plan_id, &agent).unwrap();
        assert_eq!(detail.checks[0].card_section, "Review skill");
        assert!(detail.checks[0].card_facts.is_none());
        // Read the stored proof columns straight from the table: the live
        // generation reader would add each pin's current status, which this
        // pre-cutover row never recorded.
        let (closure, card_id, installed_by) = upgraded
            .read(|conn| {
                conn.query_row(
                    "SELECT closure,card_id,installed_by FROM catalog_generation
                     WHERE generation_id='old-generation' AND agent_id=?1",
                    [&agent],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, Option<String>>(1)?,
                            row.get::<_, Option<String>>(2)?,
                        ))
                    },
                )
            })
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Vec<CatalogPin>>(&closure).unwrap(),
            vec![pin]
        );
        assert!(card_id.is_none());
        assert!(installed_by.is_none());
    }

    #[test]
    fn role_cache_migration_drops_legacy_tables_and_preserves_role_generations_and_other_consent() {
        let scratch = TestStore::new("role-cache-upgrade");
        let descriptor = legacy_descriptor(&scratch, "before-role-cache-drop.db");
        let before_drop = &MIGRATIONS[..38];
        let old = RegistryStore::open_with_migrations(&descriptor, before_drop).unwrap();
        old.db
            .with_conn_fenced(|tx| {
                tx.execute_batch(
                    "INSERT INTO role_cache(role,epoch,source) VALUES('connector_home',3,'cloud');
                     INSERT INTO project_hire_cap(project_id,cap) VALUES('p',3);
                     INSERT INTO consent_grant VALUES
                       ('hire-grant','head','hire','p',1,'c1',NULL),
                       ('head-grant','assistant','create_head','w',2,'c2',3),
                       ('register-grant','assistant','register_project','w',4,'c3',5);
                     INSERT INTO consent_request(agent_id,tool,request_key,args_digest,scope_ref,scope_epoch,created_at_ms,state) VALUES
                       ('head','agents_hire','hire','d','s',1,1,'awaiting'),
                       ('assistant','agents_create_head','head','d','s',1,1,'awaiting'),
                       ('assistant','projects_register','project','d','s',1,1,'awaiting');
                     INSERT INTO consent_request(agent_id,tool,request_key,args_digest,scope_ref,scope_epoch,created_at_ms,state,outcome_json)
                       VALUES ('head','agents_retire_hire','retire','d','s',1,1,'applied','{}');
                     INSERT INTO consent_write_plan VALUES
                       ('head','agents_hire','hire','{}'),
                       ('assistant','agents_create_head','head','{}'),
                       ('assistant','projects_register','project','{}');
                     INSERT INTO agent_audit(time_ms,agent_id,action,target_json,authorization_json,outcome_json) VALUES
                       (1,'head','agents_hire','{}','{}','{}'),
                       (2,'assistant','agents_create_head','{}','{}','{}'),
                       (3,'head','agents_retire_hire','{}','{}','{}'),
                       (4,'assistant','projects_create_workspace','{}','{}','{}');
                     INSERT INTO consent_feed_cursor VALUES ('s',1,27);",
                )
            })
            .unwrap();
        old.observe_role_gen("connector_home", 13).unwrap();
        drop(old);

        let store = RegistryStore::open(&descriptor).unwrap();
        store
            .read(|conn| {
                let count: i64 = conn.query_row(
                    "SELECT COUNT(*) FROM sqlite_schema WHERE name IN ('role_cache','role_take_request','project_hire_cap')",
                    [],
                    |row| row.get(0),
                )?;
                assert_eq!(count, 0);
                for (sql, expected) in [
                    ("SELECT group_concat(id) FROM consent_grant", "register-grant"),
                    ("SELECT group_concat(tool) FROM consent_request", "projects_register"),
                    ("SELECT group_concat(tool) FROM consent_write_plan", "projects_register"),
                    ("SELECT group_concat(action) FROM agent_audit", "projects_create_workspace"),
                ] {
                    let value = conn.query_row(sql, [], |row| row.get::<_, String>(0))?;
                    assert_eq!(value, expected, "{sql}");
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(store.role_gen_high_water("connector_home").unwrap(), 13);
        assert_eq!(store.consent_feed_cursor("s", 1).unwrap(), 27);
        let grants = store.consent_grants().unwrap();
        assert_eq!(grants[0].revoked_at_ms, Some(5));
    }

    #[test]
    fn opening_released_v37_store_migrates_session_and_pack_seed_state() {
        let scratch = TestStore::new("v38-upgrade");
        let descriptor = legacy_descriptor(&scratch, "v37.db");
        let mut released = MIGRATIONS[..36].to_vec();
        // Use the released SQL independently of the current chain so the
        // fixture cannot pick up the new schema when it records version 37.
        released.push(Migration {
            version: 37,
            statements: "ALTER TABLE workspace_root_approval ADD COLUMN volume_uuid TEXT NULL;",
        });
        let old = RegistryStore::open_with_migrations(&descriptor, &released).unwrap();
        old.db
            .with_conn_fenced(|tx| {
                tx.execute_batch(
                    "INSERT INTO session_binding
                       (ref_kind,ref,agent_id,project_root,registered_by,registered_at_ms,held_on)
                     VALUES ('session','local','agent-local','','host',1,NULL),
                            ('session','imported','agent-imported','','move',2,NULL),
                            ('session','held','agent-held','','host',3,'peer');",
                )
            })
            .unwrap();
        drop(old);

        let store = RegistryStore::open(&descriptor).unwrap();
        assert_eq!(MIGRATIONS[36].statements, released[36].statements);
        store
            .read(|conn| {
                let version: u32 = conn.query_row(
                    "SELECT MAX(version) FROM cortexkit_schema_version WHERE namespace='projects'",
                    [],
                    |row| row.get(0),
                )?;
                assert_eq!(version, SCHEMA_VERSION);
                for (sql, expected) in [
                    ("SELECT COUNT(*) FROM pragma_table_info('workspace_root_approval') WHERE name='volume_uuid'", 1),
                    ("SELECT revision FROM session_registration_clock WHERE id=1", 0),
                    ("SELECT COUNT(*) FROM pack_seed_attempt", 0),
                    ("SELECT COUNT(*) FROM pack_seed_progress", 0),
                    ("SELECT COUNT(*) FROM pragma_index_list('session_binding') WHERE name='session_binding_ended_delegated' AND partial=1", 1),
                ] {
                    let value = conn.query_row(sql, [], |row| row.get::<_, i64>(0))?;
                    assert_eq!(value, expected, "{sql}");
                }
                let mut query = conn.prepare(
                    "SELECT ref,registered_here,registration_revision FROM session_binding ORDER BY ref",
                )?;
                let actual = query
                    .query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?, row.get::<_, i64>(2)?)))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert_eq!(
                    actual,
                    [("held".to_owned(), 0, 0), ("imported".to_owned(), 0, 0), ("local".to_owned(), 1, 0)]
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn migration_38_reclassifies_legacy_worker_sessions() {
        let scratch = TestStore::new("v38-session-role-backfill");
        let descriptor = legacy_descriptor(&scratch, "v37.db");
        let old = RegistryStore::open_with_migrations(&descriptor, &MIGRATIONS[..37]).unwrap();
        let cases = [
            ("alfonso:bg_worker", "head", "delegated"),
            ("alfonso:consult-worker", "head", "delegated"),
            ("alfonso:sidekick-worker", "head", "delegated"),
            ("alfonso:oneshot-worker", "head", "delegated"),
            ("alfonso:head:agent-local", "head", "head"),
            ("raw-harness-session", "head", "head"),
            ("alfonso:bgXworker", "head", "head"),
            ("alfonso:bg_already-delegated", "delegated", "delegated"),
        ];
        old.db
            .with_conn_fenced(|tx| {
                for (id, role, _) in cases {
                    tx.execute(
                        "INSERT INTO session_binding
                           (ref_kind,ref,agent_id,harness,session_id,project_root,registered_by,registered_at_ms,role)
                         VALUES ('broca-session',?1,'agent-local','broca',?1,'','host',1,?2)",
                        [id, role],
                    )?;
                }
                Ok(())
            })
            .unwrap();
        let generation = old.generation().unwrap();
        drop(old);

        let store = RegistryStore::open(&descriptor).unwrap();
        store
            .read(|conn| {
                let mut role_by_id =
                    conn.prepare("SELECT role FROM session_binding WHERE session_id=?1")?;
                for (id, _, expected) in cases {
                    let actual: String = role_by_id.query_row([id], |row| row.get(0))?;
                    assert_eq!(actual, expected, "{id}");
                }
                Ok(())
            })
            .unwrap();

        store
            .db
            .with_conn_fenced(|tx| {
                let before = tx.total_changes();
                tx.execute_batch(session_lifecycle::V34_DELEGATED_SESSION_PREFIX_BACKFILL)?;
                assert_eq!(tx.total_changes(), before, "backfill must not rewrite rows");
                Ok(())
            })
            .unwrap();
        assert_eq!(store.generation().unwrap(), generation);
        let verification = store.verify().unwrap();
        assert!(verification.ok, "{verification:?}");
    }

    /// A store last opened by a binary whose chain ends at migration 7 gains
    /// the surviving session, role and member tables, with exactly these
    /// columns, when this binary opens it.
    #[test]
    fn opening_a_v7_store_creates_surviving_session_role_and_member_tables() {
        let scratch = TestStore::new("v8-upgrade");
        let descriptor = legacy_descriptor(&scratch, "v7.db");
        let old = RegistryStore::open_with_migrations(&descriptor, &MIGRATIONS[..7]).unwrap();
        let missing = old
            .read(|conn| {
                conn.query_row(
                    "SELECT COUNT(*) FROM sqlite_schema WHERE type='table' AND name='session_binding'",
                    [],
                    |row| row.get::<_, i64>(0),
                )
            })
            .unwrap();
        assert_eq!(missing, 0, "a V7 store has no session tables yet");
        drop(old);
        let store = RegistryStore::open(&descriptor).unwrap();
        let expected: [(&str, &[&str]); 5] = [
            (
                "session_binding",
                &[
                    "ref_kind",
                    "ref",
                    "agent_id",
                    "harness",
                    "session_id",
                    "project_root",
                    "registered_by",
                    "registered_at_ms",
                    // Added by migration 15.
                    "runner",
                    "ended_at_ms",
                    "held_on",
                    "role",
                    "registered_here",
                    "registration_revision",
                ],
            ),
            ("role_gen_high_water", &["role", "gen"]),
            ("self_identity", &["id", "self_author", "learned_at_ms"]),
            ("member_name", &["author", "display_name"]),
            ("member_box", &["author", "box_id"]),
        ];
        store
            .read(|conn| {
                for (table, columns) in expected {
                    let found = conn
                        .prepare(&format!("PRAGMA table_info({table})"))?
                        .query_map([], |row| row.get::<_, String>(1))?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    assert_eq!(found, columns, "{table}");
                }
                let unique: Vec<String> = conn
                    .prepare("PRAGMA index_info(session_binding_session)")?
                    .query_map([], |row| row.get::<_, String>(2))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert_eq!(unique, ["harness", "session_id"]);
                let is_unique: i64 = conn.query_row(
                    "SELECT \"unique\" FROM pragma_index_list('session_binding') WHERE name='session_binding_session'",
                    [],
                    |row| row.get(0),
                )?;
                assert_eq!(is_unique, 1, "one session key binds one reference");
                Ok(())
            })
            .unwrap();
    }

    /// A binary whose chain stops at migration 7 must refuse a store this
    /// binary migrated, naming the chain's current version, and leave it untouched.
    #[test]
    fn binary_without_session_migration_refuses_migrated_store_as_ahead() {
        let scratch = TestStore::new("v8-ahead");
        let descriptor = legacy_descriptor(&scratch, "v8.db");
        drop(RegistryStore::open(&descriptor).unwrap());
        let error = RegistryStore::open_with_migrations(&descriptor, &MIGRATIONS[..7]).unwrap_err();
        assert!(matches!(error, RegistryError::Database(_)));
        assert_eq!(
            error.to_string(),
            format!(
                "database: registry store is at schema version {}, ahead of this binary's highest migration 7; run a binary at or above the store's version",
                MIGRATIONS.last().unwrap().version
            )
        );
        drop(RegistryStore::open(&descriptor).unwrap());
    }

    #[test]
    fn marked_chain_allows_harmless_ahead_and_refuses_required_or_unmarked() {
        let scratch = TestStore::new("marked-chain");
        let harmless_step = SCHEMA_VERSION + 1;
        let required_step = SCHEMA_VERSION + 2;

        // 1. Opening a current store records `MIGRATION_CHAIN.needed()` in the floor table.
        let current_desc = legacy_descriptor(&scratch, "current.db");
        drop(RegistryStore::open(&current_desc).unwrap());
        let conn = Connection::open(scratch.root.join("current.db")).unwrap();
        let checked = check_schema_compatibility(&conn).unwrap();
        assert!(checked.can_serve());
        assert_eq!(checked.migrated.recorded, SCHEMA_VERSION);
        assert_eq!(checked.needed, Some(MIGRATION_CHAIN.needed()));
        drop(conn);

        // 2. A newer binary that appends one harmless step lets this binary keep serving.
        let mut with_harmless = MIGRATIONS.to_vec();
        with_harmless.push(Migration {
            version: harmless_step,
            statements: "CREATE TABLE future_harmless_note (id INTEGER PRIMARY KEY);",
        });
        let harmless_marks = [HarmlessStep {
            version: harmless_step,
            because: "additive table not read by older binaries",
        }];
        let harmless_desc = legacy_descriptor(&scratch, "harmless.db");
        drop(
            RegistryStore::open_with_marked_migrations_and_flush(
                &harmless_desc,
                &with_harmless,
                &harmless_marks,
                Some(DriveCacheFlush::Off),
            )
            .unwrap(),
        );
        let reopened = RegistryStore::open(&harmless_desc).unwrap();
        assert_eq!(reopened.generation().unwrap(), 0);
        drop(reopened);

        // 3. A newer binary that appends a required step refuses this binary.
        let mut with_required = with_harmless.clone();
        with_required.push(Migration {
            version: required_step,
            statements: "CREATE TABLE future_required_fence (id INTEGER PRIMARY KEY);",
        });
        let required_desc = legacy_descriptor(&scratch, "required.db");
        drop(
            RegistryStore::open_with_marked_migrations_and_flush(
                &required_desc,
                &with_required,
                &harmless_marks,
                Some(DriveCacheFlush::Off),
            )
            .unwrap(),
        );
        let err = RegistryStore::open(&required_desc).unwrap_err();
        assert!(matches!(err, RegistryError::Database(_)), "{err}");
        assert!(
            err.to_string()
                .contains(&format!("schema version {required_step}")),
            "{err}"
        );

        // 4. An unmarked database ahead of this chain fails closed.
        let unmarked_desc = legacy_descriptor(&scratch, "unmarked.db");
        let db = open_sqlite(&unmarked_desc).unwrap();
        db.migrate(MIGRATION_NAMESPACE, &with_harmless).unwrap();
        drop(db);
        let err = RegistryStore::open(&unmarked_desc).unwrap_err();
        assert!(matches!(err, RegistryError::Database(_)), "{err}");
    }

    #[test]
    fn journal_principal_migration_keeps_legacy_cache_actor_and_projection() {
        let scratch = TestStore::new("legacy-journal-principal");
        let descriptor = StorageDescriptor {
            module_id: "legacy-journal-test".into(),
            storage_namespace: "test".into(),
            isolation: cortexkit_store::Isolation::Module,
            backend: cortexkit_store::StorageBackend::Sqlite {
                path: scratch
                    .root
                    .join("legacy.db")
                    .to_string_lossy()
                    .into_owned(),
            },
        };
        let old = RegistryStore::open_with_migrations(&descriptor, &MIGRATIONS[..4]).unwrap();
        let request = RegisterRequest {
            project_id: Some("pj-legacy".into()),
            name: "Legacy".into(),
            request_key: Some("K".into()),
            actor: Some("original actor".into()),
            ..Default::default()
        };
        let cached =
            r#"{"result":{"projectId":"pj-legacy","name":"Legacy","generation":1,"noop":false}}"#;
        old.db.with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO registry_journal(op,payload_json,actor,request_key,created_at,response_json)
                 VALUES('register',?1,'original actor','K',123,?2)",
                params![serde_json::to_string(&request).unwrap(), cached],
            )?;
            tx.execute("INSERT INTO project(project_id,name,implicit,created_at,updated_at) VALUES('pj-legacy','Legacy',0,123,123)", [])?;
            Ok(())
        }).unwrap();
        drop(old);

        let store = RegistryStore::open(&descriptor).unwrap();
        store
            .read(|conn| {
                let columns = conn
                    .prepare("PRAGMA table_info(registry_journal)")?
                    .query_map([], |row| row.get::<_, String>(1))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert_eq!(
                    columns,
                    [
                        "seq",
                        "op",
                        "payload_json",
                        "actor",
                        "request_key",
                        "created_at",
                        "response_json",
                        "principal",
                        "stream",
                        "entry_id",
                        "log_position",
                        "origin",
                        "entry"
                    ]
                );
                Ok(())
            })
            .unwrap();
        let before = serde_json::to_value(store.enumerate(None).unwrap()).unwrap();
        assert_eq!(
            store.with_principal("direct").register(request).unwrap(),
            cached.as_bytes()
        );
        assert_eq!(store.generation().unwrap(), 1);
        store.rebuild().unwrap();
        assert_eq!(
            serde_json::to_value(store.enumerate(None).unwrap()).unwrap(),
            before
        );
        let row = store.journal_tail(0, 10).unwrap().entries.remove(0);
        assert_eq!(row.principal, None);
        assert_eq!(row.actor, "original actor");
        assert_eq!(row.request_key.as_deref(), Some("K"));
        assert_eq!(row.op, "register");
        drop(store);
    }

    #[test]
    fn journal_writer_principal_is_independent_of_actor_and_does_not_leak() {
        let scratch = TestStore::new("journal-writers");
        for (index, principal) in ["direct", "reserved:prefrontal-core", "unverified"]
            .into_iter()
            .enumerate()
        {
            scratch
                .store
                .with_principal(principal)
                .register(RegisterRequest {
                    project_id: Some(format!("pj-project-{index}")),
                    name: format!("Project {index}"),
                    actor: Some("body actor".into()),
                    ..Default::default()
                })
                .unwrap();
        }
        scratch
            .store
            .apply_entry("internal", "{}", "internal actor", None, |_| Ok(()))
            .unwrap();
        scratch
            .store
            .with_principal("reserved:other")
            .apply_entry("explicit", "{}", "another actor", None, |_| Ok(()))
            .unwrap();
        let entries = scratch.store.journal_tail(0, 10).unwrap().entries;
        assert_eq!(
            entries
                .iter()
                .map(|row| row.principal.as_deref())
                .collect::<Vec<_>>(),
            [
                Some("direct"),
                Some("reserved:prefrontal-core"),
                Some("unverified"),
                Some("entorhinal"),
                Some("reserved:other")
            ]
        );
        assert_eq!(
            entries
                .iter()
                .take(3)
                .map(|row| row.actor.as_str())
                .collect::<Vec<_>>(),
            ["body actor"; 3]
        );
        assert!(
            serde_json::to_value(&entries[0])
                .unwrap()
                .get("principal")
                .is_none(),
            "the project journal wire shape stays unchanged"
        );
    }

    #[test]
    fn implicit_id_matches_the_blake3_contract_golden_vector() {
        assert_eq!(
            implicit_project_id("/Users/example/Projects/alpha"),
            "pj-implicit1-c79cc26141bb294a"
        );
    }

    #[test]
    fn resolution_order_and_prefix_boundary_are_explicit() {
        let test = TestStore::new("resolution");
        let root = test.root.join("tree");
        let parent = root.join("repo");
        let nested = parent.join("worktrees");
        let exact = nested.join("checkout");
        let boundary = root.join("repository-other");
        fs::create_dir_all(&exact).expect("create resolution directories");
        fs::create_dir_all(&boundary).expect("create boundary directory");

        add_project(&test.store, "p-containment", None, Some(&parent));
        add_project(&test.store, "p-nested", None, Some(&nested));
        add_project(&test.store, "p-exact", Some(&exact), None);

        assert_eq!(
            test.store.resolve(&exact.to_string_lossy()).unwrap().via,
            "root"
        );
        assert_eq!(
            test.store
                .resolve(&nested.to_string_lossy())
                .unwrap()
                .project_id,
            "p-nested"
        );
        assert_eq!(
            test.store
                .resolve(&parent.to_string_lossy())
                .unwrap()
                .project_id,
            "p-containment"
        );
        assert_eq!(
            test.store.resolve(&boundary.to_string_lossy()).unwrap().via,
            "implicit"
        );
    }

    #[test]
    fn schema_enforces_root_pk_check_both_ways_and_reference_unique() {
        let test = TestStore::new("constraints");
        test.store
            .apply_entry("setup", "{}", "test", None, |tx| {
                tx.execute(
                    "INSERT INTO workspace (workspace_id, name, created_at, updated_at)
                     VALUES ('w1', 'one', 0, 0)",
                    [],
                )?;
                tx.execute(
                    "INSERT INTO workspace (workspace_id, name, created_at, updated_at)
                     VALUES ('w2', 'two', 0, 0)",
                    [],
                )?;
                tx.execute(
                    "INSERT INTO project (project_id, name, created_at, updated_at)
                     VALUES ('p1', 'one', 0, 0)",
                    [],
                )?;
                tx.execute(
                    "INSERT INTO project (project_id, name, created_at, updated_at)
                     VALUES ('p2', 'two', 0, 0)",
                    [],
                )?;
                tx.execute(
                    "INSERT INTO project_root (canonical_root, project_id, added_at)
                     VALUES ('/same', 'p1', 0)",
                    [],
                )?;
                Ok(())
            })
            .expect("schema setup");

        assert!(test
            .store
            .apply_entry("duplicate_root", "{}", "test", None, |tx| {
                tx.execute(
                    "INSERT INTO project_root (canonical_root, project_id, added_at)
                     VALUES ('/same', 'p2', 0)",
                    [],
                )?;
                Ok(())
            })
            .is_err());

        assert!(test
            .store
            .apply_entry("invalid_local", "{}", "test", None, |tx| {
                tx.execute(
                    "INSERT INTO workspace_member
                     (workspace_id, ref_kind, device_fingerprint, project_id)
                     VALUES ('w1', 'local', 'device', 'p1')",
                    [],
                )?;
                Ok(())
            })
            .is_err());
        assert!(test
            .store
            .apply_entry("invalid_remote", "{}", "test", None, |tx| {
                tx.execute(
                    "INSERT INTO workspace_member
                     (workspace_id, ref_kind, device_fingerprint, project_id)
                     VALUES ('w1', 'remote', '', 'remote-p')",
                    [],
                )?;
                Ok(())
            })
            .is_err());

        test.store
            .apply_entry("valid_local", "{}", "test", None, |tx| {
                tx.execute(
                    "INSERT INTO workspace_member
                     (workspace_id, ref_kind, device_fingerprint, project_id)
                     VALUES ('w1', 'local', '', 'p1')",
                    [],
                )?;
                Ok(())
            })
            .expect("valid local reference");
        assert!(test
            .store
            .apply_entry("duplicate_local", "{}", "test", None, |tx| {
                tx.execute(
                    "INSERT INTO workspace_member
                     (workspace_id, ref_kind, device_fingerprint, project_id)
                     VALUES ('w2', 'local', '', 'p1')",
                    [],
                )?;
                Ok(())
            })
            .is_err());

        test.store
            .apply_entry("valid_remote", "{}", "test", None, |tx| {
                tx.execute(
                    "INSERT INTO workspace_member
                     (workspace_id, ref_kind, device_fingerprint, project_id)
                     VALUES ('w1', 'remote', 'device-a', 'remote-p')",
                    [],
                )?;
                Ok(())
            })
            .expect("valid remote reference");
        assert!(test
            .store
            .apply_entry("duplicate_remote", "{}", "test", None, |tx| {
                tx.execute(
                    "INSERT INTO workspace_member
                     (workspace_id, ref_kind, device_fingerprint, project_id)
                     VALUES ('w2', 'remote', 'device-a', 'remote-p')",
                    [],
                )?;
                Ok(())
            })
            .is_err());
    }
}

#[cfg(test)]
mod path_identity_tests {
    use super::*;
    use crate::mutations::tests::Fixture;

    #[test]
    fn missing_query_tail_preserves_the_callers_case() {
        let f = Fixture::new("query-case");
        let prefix = f.dir("MiXeD");
        let path = Path::new(&prefix).join("mIxEdMissing").join("TaIl");
        let (reduced, exists) = RegistryStore::canonical_query_path(&path).unwrap();
        assert!(!exists);
        assert_eq!(Path::new(&reduced), path);
        let (existing, exists) = RegistryStore::canonical_query_path(Path::new(&prefix)).unwrap();
        assert!(exists);
        assert_eq!(existing, prefix);
    }

    #[test]
    fn missing_query_tail_canonicalizes_its_existing_symlink_prefix() {
        let f = Fixture::new("query-symlink");
        let prefix = f.dir("real");
        let alias = f.root.join("alias");
        if !crate::mutations::path_identity_tests::symlink_dir(
            Path::new(&prefix),
            &alias,
            "missing_query_tail_canonicalizes_its_existing_symlink_prefix",
        ) {
            return;
        }
        let path = alias.join("MiSsInG").join("TaIl");
        let (reduced, exists) = RegistryStore::canonical_query_path(&path).unwrap();
        assert!(!exists);
        assert_eq!(
            Path::new(&reduced),
            Path::new(&prefix).join("MiSsInG").join("TaIl")
        );
    }

    #[cfg(unix)]
    #[test]
    fn registry_review_resolve_follows_symlink_before_parent_component() {
        let f = Fixture::new("query-symlink-parent");
        let left = f.dir("left");
        let right = f.dir("right");
        let child = Path::new(&right).join("child");
        std::fs::create_dir(&child).unwrap();
        let link = Path::new(&left).join("link");
        std::os::unix::fs::symlink(child, &link).unwrap();
        for (id, root) in [("pj-left", &left), ("pj-right", &right)] {
            let git = Path::new(root).join(".git");
            std::fs::create_dir(&git).unwrap();
            std::fs::write(git.join("config"), "[core]\n").unwrap();
            f.store
                .register(RegisterRequest {
                    project_id: Some(id.into()),
                    name: id.into(),
                    roots: vec![root.clone()],
                    ..Default::default()
                })
                .unwrap();
            f.store.bind_root(root, "test").unwrap();
        }
        let query = link.join("..");
        assert_eq!(std::fs::canonicalize(&query).unwrap(), Path::new(&right));
        let resolved = f.store.resolve(query.to_str().unwrap()).unwrap();
        assert_eq!(resolved.project_id, "pj-right");
        let approval: serde_json::Value = serde_json::from_slice(
            &f.store
                .approve_root(query.to_str().unwrap(), "test")
                .unwrap(),
        )
        .unwrap();
        assert_eq!(approval["result"]["canonicalRoot"], right);

        for missing in [query.join("Missing"), link.join("missing/../../Missing")] {
            let (path, exists) = RegistryStore::canonical_query_path(&missing).unwrap();
            assert!(!exists);
            assert_eq!(Path::new(&path), Path::new(&right).join("Missing"));
        }
    }

    #[cfg(windows)]
    #[test]
    fn verbatim_mutation_input_is_still_refused_as_not_canonical() {
        let f = Fixture::new("verbatim");
        let canonical = f.dir("root");
        let verbatim = std::fs::canonicalize(&canonical).unwrap();
        assert_ne!(verbatim.to_str().unwrap(), canonical);
        for path in [Path::new(&canonical), &verbatim] {
            let (query, exists) = RegistryStore::canonical_query_path(path).unwrap();
            assert!(exists);
            assert_eq!(query, canonical);
            let missing = path.join("MiSsInG");
            let (query, exists) = RegistryStore::canonical_query_path(&missing).unwrap();
            assert!(!exists);
            assert_eq!(Path::new(&query), Path::new(&canonical).join("MiSsInG"));
        }
        let error = f
            .store
            .register(RegisterRequest {
                name: "verbatim".into(),
                roots: vec![verbatim.to_str().unwrap().into()],
                ..Default::default()
            })
            .unwrap_err();
        assert!(error.to_string().starts_with("not_canonical"), "{error}");
    }

    #[cfg(windows)]
    #[allow(unsafe_code)]
    fn volume_serial(path: &Path) -> u64 {
        use std::os::windows::ffi::OsStrExt;
        use windows_sys::Win32::Storage::FileSystem::{GetVolumeInformationW, GetVolumePathNameW};
        let path: Vec<u16> = path.as_os_str().encode_wide().chain(Some(0)).collect();
        let mut volume = vec![0u16; 32768];
        assert_ne!(
            unsafe { GetVolumePathNameW(path.as_ptr(), volume.as_mut_ptr(), volume.len() as u32) },
            0,
            "{}",
            std::io::Error::last_os_error()
        );
        let mut serial = 0;
        assert_ne!(
            unsafe {
                GetVolumeInformationW(
                    volume.as_ptr(),
                    std::ptr::null_mut(),
                    0,
                    &mut serial,
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    0,
                )
            },
            0,
            "{}",
            std::io::Error::last_os_error()
        );
        u64::from(serial)
    }

    #[cfg(windows)]
    #[test]
    fn directory_device_ids_equal_the_volume_serial() {
        let f = Fixture::new("volume");
        let a = f.dir("a");
        let b = f.dir("b");
        let serial = volume_serial(Path::new(&a));
        assert_eq!(device_id(Path::new(&a)), Some(serial));
        assert_eq!(device_id(Path::new(&b)), Some(serial));
    }

    /// On Windows set CK_TEST_VOLUME_A and CK_TEST_VOLUME_B to existing directories
    /// on different volumes, then run `cargo test --workspace --all-targets --locked
    /// directory_device_ids_differ_across_volumes -- --ignored`.
    #[cfg(windows)]
    #[test]
    #[ignore = "requires two independently mounted volumes"]
    fn directory_device_ids_differ_across_volumes() {
        let a = std::env::var_os("CK_TEST_VOLUME_A").expect("set CK_TEST_VOLUME_A");
        let b = std::env::var_os("CK_TEST_VOLUME_B").expect("set CK_TEST_VOLUME_B");
        let a = Path::new(&a);
        let b = Path::new(&b);
        assert_ne!(
            volume_serial(a),
            volume_serial(b),
            "choose different volumes"
        );
        assert_eq!(device_id(a), Some(volume_serial(a)));
        assert_eq!(device_id(b), Some(volume_serial(b)));
        assert_ne!(device_id(a), device_id(b));
    }
}
