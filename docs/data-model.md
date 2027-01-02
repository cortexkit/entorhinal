# Data model

A Fonso is your long-lived AI partner.

entorhinal keeps its registry in one SQLite database per machine: the registry
journal, the tables derived from it, and machine-local operational state. This
document lists the tables, says which are shared through the hub's identity log and
which stay on the machine, and describes the journal and migrations.

Code: `crates/entorhinal-core/src/lib.rs` (opening, migrations 1, 2, 5 and 8),
`binding.rs` (3), `agent/schema.rs` (4), `ownership.rs` (6), `log_schema.rs`
(7), `move_store.rs` (9), `agent/consent.rs` (10), `mutations.rs` (the journal,
`verify`, `rebuild`), `read_connection.rs` (reads).

## 1. The store

- **Location.** The subc daemon chooses the database path and passes it to the
  module in a storage descriptor when the module starts (`on_hello_ack` in
  `crates/entorhinal-module/src/main.rs`). entorhinal never picks or guesses a
  path. Requests that need the store fail with `store_unavailable` if it could
  not be opened. Stores that share the old way fail instead with
  `legacy_sharing_unsupported`; see [Sharing between machines](sharing.md#when-something-is-wrong).
- **Permissions.** The storage library creates the store folder and files
  owner-only. See [SECURITY.md](../SECURITY.md).
- **One writer.** Opening the store takes a single-writer lease, a kernel
  advisory lock released when the holder exits. If a previous process still
  holds it, the module retries for up to 10 seconds and reports `Degraded`
  health meanwhile, then gives up.
- **WAL.** The store runs in WAL mode. Reads use a separate read-only
  connection that refuses a database not in WAL mode; each read sees one
  committed snapshot, including its journal generation, and never waits for a
  writer. The store must be on a local disk: WAL and its shared-memory file do
  not work on network shares.
- **Backup.** The `engram-catalog.json` beside the database lists the portable
  store and the `entorhinal/plan-facts` filetree. Its sole file,
  `plan-facts/plan-facts.json`, is a versioned JSON object of at most 1,024 bytes.
  A local store publishes it at startup and updates it after committed fleet
  changes; a foreign store does not publish facts. It contains `v: 1` and, when
  this computer belongs to a group, that group's ID and up to five other current
  computers' IDs and display names. Named computers come first, then ID order;
  if the object is too large, computers are dropped from the end without
  shortening names. Backup and Restore captures it after the database and uses
  it only for the preview. It never places the backed-up file in the live store.
- **Restored join history.** The private `restored-joins.json` beside the
  database lets Magic Context catch up on project ID changes from a restored
  computer. Its versioned JSON contains `v: 1` and `restored_from`, with the
  eight most recently restored source computers, newest first. Each entry has
  a `machine_id` and that backup's completed `joins` in sequence order. Restore
  replaces the entry for a source computer, and undo restores the prior file.
  An own-backup restore that keeps its group and its database join history
  needs no new entry. The file is not part of the backup catalog. Joining or
  leaving a group keeps it; foreign-store adoption and computer replacement
  clear it when they also clear the database join history.

Tests: `open_retries_while_a_predecessor_still_holds_the_lease`,
`open_gives_up_on_a_lease_held_past_the_budget`,
`a_non_lease_open_error_fails_once_without_retrying`,
`missing_descriptor_signals_without_opening_a_store`,
`wal_reads_and_liveness_answer_prewrite_state_before_a_parked_writer_is_released`.

## 2. The registry journal

`registry_journal` is the source of truth for everything in the derived tables
(section 3). Each row records:

| Column | Meaning |
|---|---|
| `seq` | Order. The store's **generation** is the highest `seq`, or 0 when empty. |
| `op`, `payload_json` | The operation and the values it wrote. |
| `actor` | The actor the request named, if any. |
| `principal` | The route principal that was admitted (`direct`, `reserved:<module>`, `entorhinal` for the module's own writes, `agent` for consent-authorized tool writes). Absent on rows written before the column existed. |
| `request_key`, `response_json` | The request key and the stored reply, so a retry returns the same bytes. Unique across operations. |
| `stream` | `shared` or `local`. |
| `entry_id`, `log_position`, `origin`, `entry` | Identity-log metadata: the entry's id and position, whether it was written `here` or received from the `log`, and its exact bytes. |

Rules:

1. A mutation appends its journal row and updates the derived tables in one
   transaction. A refused request appends nothing.
2. A journal row carries the values the mutation wrote (minted ids, binding
   tokens, epochs, Fonso after-images, the authorization of a tool write), so
   replay never re-reads the disk, re-validates, or mints new values.
3. Writes that do not change the derived tables never touch the journal:
   session bindings, local role enrollment, move checkpoints, consent state and
   the liveness mirror.

Migration 60 drops the workspace document table. Existing document writes and
shared rows remain in history, but replay no longer restores their contents.

Tests: `journal_principal_labels_are_pinned_and_refused_routes_append_nothing`,
`requests_attribute_all_project_and_secondary_binding_rows_to_the_bound_principal`,
`request_keys_cache_original_reply_across_restart_and_reject_cross_op_reuse`,
`move_apis_do_not_append_journal_rows`.

## 3. Tables

**Shared and derived.** Sent through the identity log when it is enabled
([hub-log-contract.md](hub-log-contract.md)), and rebuilt from the
journal:

| Table | Holds |
|---|---|
| `workspace` | Workspace ids, names and timestamps. |
| `project` | Project ids, names, and whether a project is implicit. |
| `project_workspace` | Which workspace each project is placed in. |
| `project_alias` | Old project ids that resolve to a current one. Aliases of implicit ids are not shared. |
| `project_root_key` | Machine-neutral root keys (`remote` as `owner/repo`, or `label`) per project. |
| `folder_presence` | A computer has at least one registered folder for a project (one row per root key, including a null key) or a workspace (no key). Contains no paths, approvals, counts or timestamps. |
| `placement_state`, `placement_fact` | Shared placement state and facts. |
| `agent` | Fonso identity: name, tag, labels, role, placement, avatar, GitHub identity, supervisor, and retirement or merge. |
| `agent_name_claim` | Active and released name claims, one active claim per Fonso and per name in a namespace. |
| `member_name`, `member_box` | Machine display names and box ids, keyed by author. |
| `catalog_pin_set`, `catalog_pin` | A Fonso's shared package pins, root ranges and canonical pin digest. `catalog.pin` is never an identity-feed op. |
| `user_profile`, `user_expertise` | The optional fleet-wide user fields and workspace/project expertise. Changes use `user.set`, never the Fonso or project history feeds. Scope deletion cascades to expertise in the same transaction. |

`agent.supervisor_agent_id` is an optional Fonso ID. A hiree can point to its
project's live head. Project and workspace heads can point to a live workspace
head in the same workspace, without cycles. A project head's workspace comes
from `project_workspace`, not the Fonso row's `workspace_id`. Changing the link
writes a shared `agent.set_supervisor` after-image visible in `agent.changes`.

`project_pack` is a shared, journal-derived table that holds one optional pack
identity and its setter and timestamp per project. `project_pack.set` replaces
that record or clears it with `pack: null`; deleting the project clears it too.
The operation travels in the shared identity log but is excluded from
`agent.changes` and the project history tail.

`folder_presence.set` replaces complete key sets for the changed subjects of
one computer. An empty set deletes that computer's rows for the subject. A
workspace's set can only be empty or contain a single null. Each computer may
only attest its own folders. Aggregated snapshots exclude this table; an
installation from a new fleet snapshot clears it, and each computer publishes
its own facts again. A disabled identity log records the facts in the local
journal instead.

**Local and derived.** Rebuilt from the journal, never shared:

| Table | Holds |
|---|---|
| `project_root` | Each registered root's canonical path, its project, and its root key. |
| `root_binding` | The checkout bound at each root: incarnation token, registration epoch. |
| `retired_binding` | Past bindings and why they ended (`removed` or `replaced`). |
| `root_approval` | Approvals, keyed by registration epoch. |
| `root_owned_remotes` | A root's owned-remote override. No row means `origin`; an empty list means none. |
| `derived_root_parent` | Worker containers attached to a root's binding. |
| `workspace_member` | Local and remote project membership of workspaces. |
| `workspace_root` | The operator-set root folder of each workspace. Absent means "no root", never a guessed one. |

**Local operational state.** Never shared and not rebuilt from the journal;
`rebuild` leaves these alone:

| Table | Holds |
|---|---|
| `identity_log_state` | Log state, applied position, last seen head, and a saved enable plan. |
| `pending_entry` | Retained historical pending rows, counted by `identity_log.status`. The hub writer does not use this table. |
| `hub_attempt`, `hub_attempt_send`, `hub_local_reply` | Hub write attempts, durable send bodies and stored local replies. |
| `hub_held_epoch`, `role_gen_high_water` | Held fleet epochs and the role-generation floor used by the lease service. |
| `first_list_place` | Last known places and archive records saved until the restored computer publishes its first shared snapshot and residence records. |
| `hub_own_start` | Committed request and restart checkpoint for beginning to sync on this computer alone, including the pins before and after renewal. |
| `session_binding` | Session reference to host session bindings. |
| `agent_data_ref` | References to a Fonso's data that no session runs, one row per `(agent_id, ref_kind, ref)`. Set by the orchestrator, carried by moves and archives, and cleared when the Fonso leaves or a store from another machine is adopted. |
| `user_request` | Original user.set bodies and replies, including no-ops; request-key reuse is checked locally and receipts survive rebuild. |
| `self_identity` | This machine's own author pseudonym, once learned. |
| `member_name_sync` | The computer name Callosum reported when this machine last took or was given its display name. Cleared when a store from another machine is adopted. |
| `agent_move`, `move_setting` | Move checkpoints and the lid-close setting. |
| `project_folder_job` | Project folder job checkpoints and request-key receipts, including any registration still settling on the hub. No credentials. |
| `consent_grant`, `consent_request`, `consent_write_plan`, `consent_feed_cursor` | Consent state. |
| `agent_audit` | The Fonso tool audit. |
| `catalog_registry`, `catalog_scope_map`, `catalog_registry_key`, `catalog_feed`, `catalog_status`, `catalog_defaults`, `catalog_publisher_grant`, `catalog_audit` | Local catalog trust, authenticated status and signed defaults, and publisher authority. |
| `catalog_plan`, `catalog_generation`, `catalog_transition` | Local catalog preparation, activation and transition receipts (each applied plan or generation transition's argument digest and original result, so a repeat returns the same result); never journaled or exported. |
| `catalog_review_v2`, `catalog_review_v2_attempt` | Install reviews from `catalog.review_prepare` (and v2 hire and agent-tool reviews), with the archive member behind each `source_ref`, and each `catalog.review_apply` request key's outcome. Reviews are dropped 30 days after they expire; attempts 30 days after their last change. Never journaled or exported. |
| `theme_install`, `theme_status` | One installed theme per name, with its local file inventory, registry identity and last observed listing. A separate signed status hold per name and version survives removing or replacing the installation. Both tables are cleared on restore onto another computer. |

Session upkeep keeps head chat bindings (the default when no role is sent)
indefinitely. It prunes delegated bindings more than 365 days after they end,
along with their network history, unless the Fonso has an open move.

Tests: `consent_state_is_local_persistent_and_not_rebuilt_or_exported`,
`hub_remote_project_removal_cascades_and_retires_bindings`.

## 4. Verify and rebuild

`verify` copies one committed snapshot to a private connection and checks it
without touching the live file: local workspace membership must match
placements, root keys must match the disk, Fonso placement must be consistent,
and replaying the whole journal into empty derived tables must reproduce every
derived table exactly. It reports each table's missing and unexpected rows,
and `ok` is true only if all of it holds.

`rebuild` performs the same replay on the live store, in one transaction, and
reports what changed. It is a recovery tool: the derived tables become exactly
what the journal says.

Tests: `clean_verify_replays_and_preserves_every_table_byte_for_byte`,
`corrupt_verify_reports_all_tables_and_rebuild_repairs_the_same_difference`,
`replay_error_returns_an_error_and_rolls_back_every_table`.

## 5. Migrations

Migrations are recorded in the store under the namespace `projects` (kept from
before the module was named entorhinal; changing it would re-run migration 1).

| Version | Adds |
|---|---|
| 1 | The journal and the project, workspace, root and alias tables. |
| 2 | A workspace root column. |
| 3 | Root bindings, retired bindings and approvals. |
| 4 | Fonsos and name claims. |
| 5 | The journal's `principal` column. |
| 6 | Owned-remote overrides. |
| 7 | The identity log: journal stream and entry columns, `identity_log_state`, `pending_entry`, root keys, and `workspace_root` (root paths move out of `workspace`). |
| 8 | Session bindings, self identity, and member names, among other historical changes. |
| 9 | Move checkpoints and the lid-close setting; session bindings may lack a session key. |
| 10 | Consent state and the audit. Also introduced per-project limits on agent-requested hires, later removed in version 39. |
| 11 | Catalog registry trust, held status, publisher grants and audit. |
| 12 | Shared catalog pin sets and pins; local plans, generations and transition receipts (the recorded result of each applied plan or generation transition). |
| 18 | Shared user profile and scoped expertise, scope-deletion triggers, and local user request receipts. |
| 29 | Machine-local, journal-derived workspace root approvals tied to the folder's filesystem identity. Existing roots remain unapproved. |
| 34 | Backfills `delegated` on machine-local session bindings whose stored head role conflicts with a known delegated registration prefix. No journal row is written. |
| 35 | Index `session_binding_session_id` on `session_binding(session_id)`, so `agent.retired_chats` finds the other bindings holding a session id without scanning. |
| 39 | Drops the obsolete role cache and per-project limits on agent-requested hires. Removes requests, plans, grants and audit rows for the removed hiring, head-creation and hire-retirement tools; other consent state stays. |
| 54 | Adds source-specific GitHub skill pins to `catalog_install_pin`. The install journal still reproduces both roots and closure. `catalog_install_source_failure` holds only the current computer's prefetch hash failure, outside the journal. |
| 55 | Adds `folder_presence`. A background reconciler reports existing folders after open; the migration itself does not backfill rows or write journal entries. |
| 57 | Adds `project_folder_job`, a machine-local table. Opening a store from this computer recovers unfinished jobs; the migration itself does not touch checkout folders. |
| 58 | Adds the machine-local `catalog_review_v2` and `catalog_review_v2_attempt` tables for install review v2. No journal row is written. |
| 67 | Adds the shared `catalog_auto_updates`, `catalog_auto_update_audit`, and `catalog_auto_update_tried` projections, and a machine-local `catalog_auto_update_offer` cache bound to the exact offer and installed base. Migration does not set the switch. |
| 73 | Adds the machine-local `agent_data_ref` table, empty. No journal row is written. |
| 91 | Adds machine-local `first_list_place`, empty. A restore saves known Fonso locations here before clearing the old cache. |
| 92 | Adds machine-local `hub_own_start`, empty. It tracks setup from the move receipt through the first shared snapshot. |
| 93 | Adds the machine-local `theme_install` and `theme_status` tables, empty. No journal row is written. |

Migration 17 adds nullable `session_binding.held_on TEXT` (null for existing
and locally created rows) and a partial index ordered by
`(agent_id, registered_at_ms DESC, ref_kind, ref)` where `ended_at_ms IS NULL`.
It records the machine retaining a moved finished session's data and supports
open-only session paging without scanning the finished backlog.

Opening a store applies every migration it lacks, once. A store whose recorded
version is ahead of the binary's highest migration is refused ("registry store
is at schema version N, ahead of this binary's highest migration M"), because
the chain is not guaranteed to be additive and a binary cannot query tables it
does not know. The fix is to run a binary at or above the store's version;
downgrading a store is not supported.

Tests: `binary_without_session_migration_refuses_migrated_store_as_ahead`,
`journal_principal_migration_keeps_legacy_cache_actor_and_projection`,
`migration_9_preserves_part1_bindings_and_session_index`,
`consent_schema_upgrades_existing_store_without_changing_the_journal`.
