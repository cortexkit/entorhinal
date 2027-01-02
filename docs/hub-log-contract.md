# Hub log contract

A Fonso is your long-lived AI partner.

The identity log is how an operator's machines share registry identity. It
lives on the NATS hub in stream `HUB_IDLOG`, on `ck.fleet.idlog`. Entorhinal
signs records through the vault and seals their bodies under the fleet epoch
key. Each machine verifies and applies entries to its own store and serves
reads from that copy. Sharing is optional; a standalone store starts with it
disabled. [Sharing between machines](sharing.md) is the operator guide.

Code: `crates/entorhinal-module/src/shared_write.rs` (routing writes),
`hub_write.rs` and `hub_identity_log.rs` (hub writes and tail), `catch_up.rs`
(restart), `enable.rs` and `hub_switch/snapshot.rs` (enable and join), and
`member.rs` (machine names). `crates/entorhinal-core/src/shared_entry.rs`,
`remote_apply.rs`, `enable_state.rs` and `pending.rs` own the shared images,
local application, snapshot install and durable attempts.

## Reconciling split history

`ck hub join` uses `hub.reconcile_report {}` when the surviving log diverges
from this computer's history. Each local `items` entry describes the affected
`subject` (`kind`, `id`, and nullable `name`), its `action`, and the writer's
nullable `writer_name`. For a Fonso name collision, `renamed_to` shows the name
the carry will use against the reviewed branch. `hub_added` shows the first 50
entries on the surviving branch after the common prefix, with `total` and
`more` counts. The digest covers both previews along with the blockers and
permission witnesses. Offline witnesses may still hold permission changes.

The incident names the hub whose list was compared, even if this computer
still has another hub installed. Before apply, choosing a reachable hub with
this computer's entire applied list, an empty hub, or another fleet ends the
incident and resumes normal tailing, seeding, or join review. Choosing another
divergent hub in the same fleet opens a new incident. An unknown, moving, or
unreachable hub cannot change the incident. If the incident's own hub regains
the entire applied list, the incident ends automatically only if Connected
Devices has not acknowledged the permission hold. Otherwise review and apply
the report to complete permission recovery, even when nothing needs carrying.

`hub.reconcile_apply` takes the reviewed `report_digest` and choices by entry
ID. For destructive changes, choose `apply_again` or `leave_untouched`
explicitly. For other local changes, use `carry` or `drop`.
Apply refuses before prompting unless Callosum advertises `permission-recovery/v1`
and confirms that permission consumers are durably paused for this incident.
After confirmation and revalidation, apply saves the recovery ID and witness
list, gets Callosum's acknowledgment that recovery has started, and keeps a
`store.db.pre-reconcile-*` backup before resetting the local store. Reset installs
the reviewed hub in the same transaction that gives up the old list. The RPC
returns `running` as soon as the backup and replay checkpoint are durable.
Catch-up replays the hub branch (`replay_hub`), carries confirmed local changes
(`replay_local`) and restores local roots before finalizing (`finishing`). It
resumes the saved checkpoint on restart and keeps the backup on completion.

Poll `hub.reconcile_status {}` for `none`, `pending_review`, `running`,
`failed`, `waiting_permissions`, or `done`. Running and failed replies
include the phase, `done` and `total` progress counts, and the backup path.
A retryable outage leaves the state `running` and adds an `error` until
replay advances. Completed registry replay also reports the Fonso renames.
It remains `waiting_permissions` unless Callosum reports `complete` or
`overridden`. Callosum being unreachable, not knowing about the recovery, or
replying with an unrecognized status does not count as completion. Once a
terminal phase is recorded, reads report `done` after registry replay, even
after a restart, without asking Callosum again.

### Permission recovery evidence

Permission recovery uses unsealed, signed fleet records in `KV_residence`.
Only the origin signs `recovery.hold.<incident>.<origin>` and
`recovery.start.<incident>.<recovery>.<origin>`. The start pins the surviving
hub sequence, sorted witness IDs and one episode per witness. A null episode
requires the witness's first verified admission after that sequence. A witness
can still prove records from an episode removed after the start, but cannot
replace it with a signature from a later episode. Its evidence is stored under
`recovery.page.<recovery>.<signer>.<index>`,
`recovery.receipt.<recovery>.<signer>` and `recovery.done.<recovery>.<signer>`.
The body, key, signer, signature, membership episode, fleet and hub must all
agree. Unknown keys or an unapplied start position are not evidence.

Migration 86 adds the local evidence table and its revision. Confirming a
reconciliation saves the hold and start intents with the plan. The origin
signs them using its surviving episode when known, or after a verified
admission if it had no surviving episode at the start. Confirming and replaying
the registry do not wait for signing. The origin publishes the hold and start;
the bucket watch and peer relay deliver them to other computers. Each computer
records its own completion in the local incident table (migration 88). The
worker asks Callosum at most once a minute per open incident, and again when it
verifies new evidence for that incident. While waiting it caches a health
sentence, using computer names from the shared list when Callosum names the
computers it is waiting for. The health query does not ask Callosum or the store.

The tables are not journaled or carried in a shared image, move or join. A
same-fleet reconciliation keeps them locally, including unsigned intents; a
new fleet join, store adoption and replacement restore discard them. Returning
from an unapplied hub join keeps the original store's records. An existing
record never becomes evidence for a different fleet or hub.
Ending an unapplied incident drops its queued intents; they are not published or
relayed after the incident ends. Connected Devices ends its own hold when the
hub changes; the local recovery status is retained until that is confirmed.

An envelope is at most 15,872 bytes. The hub's 16,384-byte message limit
includes the JetStream create headers; reserving 512 bytes for that framing
keeps the existing bucket configuration compatible with older computers.
Recovery leaves 4 MiB of the bucket unused by new evidence so moves, residence
and role renewals can still write. Publication saves verified bytes locally
before it creates a key at revision zero. A retry sends those bytes again if
the key is absent; it never replaces an existing record. The hub write checks
the stream sequence as well as the key's revision, so concurrent writes cannot
invalidate the space check unnoticed.

A receipt checks the pair count and the ordered, gap-free page sequence. Its
`pages_sha256` hashes the concatenated raw 32-byte digests of the pages' RFC
8785 `pairs` arrays. Each key occurs once, strictly ascending across pages. A
verified `done` record and a receipt already checked in full stay visible when
the pages are gone. A start is settled when every witness has a verified `done`
or a verified removal. Its pages are no longer published or relayed. Once
Callosum has ended recovery on a computer, that computer deletes its own pages
of settled starts from the bucket before dropping its local copies. The origin
also deletes the pages of removed computers. Deletes compare the revision of
the verified value, and a delete marker never permits recreating a key.

After 400 days, maintenance deletes any remaining records signed by this
computer, then removes all local evidence for the finished incident in the same
transaction that marks it expired. The small local incident row stays: an old
envelope that matches the expired incident's fleet, hub and key is accepted as
a no-op and never reopens recovery. An unreachable current bucket postpones
expiry. Nothing is deleted to make room or while the incident is open here.

`hub.admit_move` refuses `recovery_open` while an incident for the current hub
is open. Joining a different group or repairing a hub that cannot be reached
is still allowed. If an offline repair changes the current hub, the old local
evidence stays, but the relay still serves only the current hub's scope. The
old incident still affects health until Callosum ends it (a person can override
it there); it does not block moves of the new hub. The old local evidence then
expires without attempting to delete from the old bucket.

## What is shared

- Workspace identity: `workspace`.
- Projects and placement: `project`, `project_workspace`, `project_alias`,
  `project_root_key`, `placement_state`, `placement_fact`. Aliases of implicit
  (path-derived) project ids do not travel.
- Fonso identity: `agent`, `agent_name_claim`.
- Machine identity: `member_name`, `member_box`.
- Package pins and user profile: `catalog_pin_set`, `catalog_pin`,
  `user_profile`, `user_expertise`. Profile changes are excluded from the
  Fonso and project history feeds.

New snapshots omit the retired workspace document table. Upgrade receivers
before installing a new snapshot; receivers that still expect that table can
refuse it. Upgraded receivers ignore the table in historical entries and
snapshots without changing their recorded bytes.

Root paths, bindings, approvals, owned-remote overrides, workspace root paths,
session bindings, move checkpoints and consent grants stay on their machine.
A shared Fonso tool write carries its authorization for verification and replay,
not the grant itself. See [Data model](data-model.md) for storage details.

The log is separate from `KV_residence`, the hub bucket carrying Fonso
residence, role leases, handback requests and [move records](agent-move-contract.md).
Fonso claims are durable; holding a role requires a live lease. A bad KV
record affects its own key rather than stopping the entire watch. Computer
holders are daemon box ids. An existing hub may also contain a historical
`engram:<author>` holder or member-name author key. This id is preserved but
is not a Callosum peer id. See the [consumer contract](module-surface.md#sessions-claims-and-roles).

An archived `residence.<agent_id>` record uses
`"holder": {"kind": "archive", "archive_id": "<32 lowercase hex digits>"}`.
Its `holder_ep` is absent or zero: the archive names a file, not a member
episode. It is an ordinary successor at the next claim generation, not a first
claim, snapshot seed or forced take. The body is signed and sealed by the same
record protocol; when the preceding generation is known, its computer holder
and episode must match the writer. The computer holder remains a string with
unchanged encoding and signing input. An unknown holder kind or invalid archive
fails closed on that key as `claim_integrity_failed`; older builds do the same
for the `archive` holder.

`agent.archive` writes the archive holder by compare-and-swap against the
source's computer claim after engram reports that the file is written. The
location then reads `archived`; the Fonso identity does not change.
`agent.restore` compares against the archived claim and writes a computer
claim at the next generation. The new holder and episode must match the
current member that signs the restore claim. See [Archive and restore](agent-move-contract.md#12-archive-and-restore).

A hub switch carries an existing signed archive record forward byte for byte,
just as it carries a computer claim. Do not create an archive record until all
computers and location consumers (including Prefrontal, the phone and the
desktop) accept the new status. All computers must accept the restore transition
before any computer writes it.
A lost archive does not make a Fonso eligible for `agent.take`; retire the
Fonso instead.

## Shared writes

The ordinary shared-write dispatcher considers these operations
(`shared_candidate` in `shared_write.rs`):

- Projects and workspaces: `project.set_domain`, `placement.backfill`,
  `register`, `assign_workspace`, `upgrade_implicit`,
  `project.remove`, `workspace.remove`, `project.merge`, `seed_import`,
  `add_root`, `refresh_root_key`, `attach_root`, `move_root_to_new_project`.
- Profile and machine name: `user.set`, `member.set_name`.
- Fonso identity: `agent.repair_workspaces`, `agent.apply_avatar_manifest`,
  `agent.create`, `agent.rename`, `agent.update_tag`, `agent.set_labels`,
  `agent.set_avatar`, `agent.set_github_identity`, `agent.dispose`,
  `agent.merge`. `agent.import` is not a shared candidate.

A candidate can still be a no-op or change only local state. Shared Fonso tool
writes and catalog pin installs reach the hub writer through their own dispatch
paths.

The writer waits for the local tail to reach the expected hub head, previews
what would change, then records the attempt and its send bytes before asking
the hub to append. It checks the fleet epoch before sending. No local change
is committed on the strength of an unconfirmed append. A lost reply is settled
against the original position and send bytes before the writer can try a new
position. The request key lets a retry recover the original reply rather than
performing the mutation again. A contended writer can refuse
`identity_log_contended`. With sharing off, writes stay local.

Some shared operations require every current member to advertise a capability
in its signed `node.<box>` record. If the hub cannot read or verify a member's
advertisement, the write refuses with `hub_unavailable` and
`detail: {class: "transient", op, computers}`. The named computers are those
whose support could not be checked; retry rather than asking them to upgrade.
Only when the checks complete without errors can a missing advertisement or
capability cause `peer_build_too_old` (or `fleet_not_ready` for setting a
supervisor or clearing project placement). See the [served refusal example](../test-vectors/projects-place-v1/rootless-sharing-unavailable.json).

Tests: `hub_snapshot_registration_binding_recovers_after_publish_and_reports_replaced_checkout`,
`hub_snapshot_tool_consent_settles_after_publish_and_restart`.

## Catch-up and snapshots

The installed tail starts at the saved position, verifies each next record,
and applies it in a transaction with the local journal and position update.
Applying a hub entry advances both `lastAppliedPosition` and `lastSeenHead`.
The tail does not skip a gap or an entry it cannot verify or apply. Reads
still use the last committed state; they never wait for the hub.

On an empty hub, enable saves a snapshot plan before publishing. The canonical
image is split into consecutive parts. A reader checks the part numbers,
identity and digest and installs only a complete snapshot. The initial
residence and role records must also be verified. A retry uses the saved plan
and settles the existing parts rather than starting a different snapshot.
The [snapshot vector](../test-vectors/hub-snapshot-v1/README.md) pins the part
format and entry id. `engram_through` is the log position the snapshot starts
from: 0 for a new account, but nonzero in snapshots written when an account
moved its earlier engram-hosted log to the hub, where it is the last engram
position the snapshot already contains. The snapshot ends at that base plus the
number of parts.

Tests: `hub_snapshot_enable_resumes_after_part_and_seed_and_empty_member_joins`,
`hub_catch_up_resumes_saved_enable_and_joins_disabled_store_then_applies_tail`.

## Enable and join

`identity_log.enable` (`ck projects log enable`) needs a Direct route without
flow scope. It returns immediately if the hub log is already installed, and
resumes a saved native enable plan if there is one.

- **Empty hub:** check the local registry and whether Fonsos were imported,
  then ask for Verify it's you. `--without-agents` is for a fleet that has
  no Fonsos to import. Declining saves no plan. After approval the write
  path reads the head again, in case another machine bootstrapped meanwhile.
- **Populated hub:** install the snapshot on an empty local registry, then
  follow the tail. A non-empty registry refuses `join_requires_empty_registry`.
  An empty registry can join in the background without a command.

After a restart, catch-up finishes a saved enable plan; `identity_log.enable`
can also finish it directly. A verified existing hub snapshot can be installed
without starting a new fleet or replacing its contents.

Test: `hub_served_enable_guards`.

## Vouching for another computer's key

A computer that joins a fleet by pairing with one member can read log entries
from members it never paired with. The member it paired with vouches for them:
it writes a signed `member.vouch` entry naming the other computer's fleet-record
keys. Like `member.key`, `member.removed` and `member.admitted`, the entry is
unsealed, so a computer can read it before it holds the fleet key. Its body
rejects unknown fields:

| Field | Value |
|---|---|
| `vouch_kind` | `ck-fleet-member-vouch/v1` |
| `fleet_id` | entry id of the first log entry; a vouch for another fleet is ignored |
| `box_id`, `episode` | the computer vouched for, never the writer, and its membership episode |
| `fingerprint` | its Connected Devices fingerprint, 32 lowercase hex digits |
| `version`, `pub` | its current key |
| `history` | every key the writer verified for that episode as `{version, pub}`, including the current one |

A vouch verifies that computer's log entries and grants nothing else: no
pairing, tools, approvals, vault keys, residence, roles or moves. The one KV
read that uses it is the check that a member supports a shared operation.

- Direct knowledge wins. Vouches for a computer this one has paired with, now
  or earlier, are ignored.
- Trust is one hop. The voucher must itself be known directly, and a person must
  have paired it (`verified_by_person` in Callosum's `callosum.computers_read`).
  Vouched keys are never saved as direct ones and can't support another vouch.
- A vouch does not outlast a removal. It covers one episode, so it can't
  readmit a removed computer. When the voucher is removed, its vouches cover
  only entries up to and including that removal.
- Each voucher's latest vouch counts. Two vouchers agree if either one's current
  key is in the other's `history`; a different fingerprint alone is no conflict.
  If they disagree, or the keys contradict a signed removal, none of the vouches
  count and the log is held with `vouch_conflict`. Pair the two computers
  directly to resolve it.

The remaining risk is a compromised voucher: it can sign as a computer it
vouches for until the reader pairs with that computer.

A computer vouches for every computer a person paired with it, and for departed
ones whose keys it verified, once every member lists `member.vouch` in its
`shared_ops`. Older builds stop at an entry they can't read, so one that has
caught up but does not list it blocks publication. A computer that has published
neither a key in the log nor a node record has never caught up and does not
block, since it may be waiting for the vouch. The `hubVouchBlockedBy` health
metric names the computers that do block.

Tests: `hub_membership_vouch_lets_a_third_computer_follow_an_offline_member`,
`hub_membership_vouch_rescues_a_computer_already_held_at_an_unknown_writer`.

## Machine names

`member.set_name {display_name}` names this machine through the log. It is
Direct only (`caller_forbidden` otherwise). The trimmed name must have 1–64
characters (`display_name_invalid`). Naming requires enabled sharing and the
machine's own author id. Moves can target a current member by this display
name. An author id and its display name are distinct; a name is not a peer id.

## Status

`identity_log.status` and `ck projects log status` read local state. The reply
keeps `state`, `lastAppliedPosition`, `lastSeenHead`, `pendingWriteCount`,
`lastError` and `lastErrorAt`. `lastError` and `lastErrorAt` are null when no
error has been recorded. `hubReady` is present only when the hub backend is
selected; it reports whether the residence watch is ready. `pendingWriteCount`
counts the store's retained pending rows, not the hub writer's attempt ledger.

In normal operation `state` is `disabled`, `enabling` or `enabled`. A hub
setup check can report `hub_switch_waiting` or `hub_migration_mismatch`.
A tail failure can report `log_gap`, `log_verify_failed` or `apply_failed`.
Health exposes the same state as `identityLogState` alongside log progress
and the last-error fields.

Test: `identity_log_status_reads_durable_progress_and_pending_count_without_writing`.
