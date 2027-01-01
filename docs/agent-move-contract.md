# Fonso move contract

A Fonso is your long-lived AI partner.

A move hands an idle Fonso, with its sessions and their data, from the machine
that holds it (the **source**) to another of the operator's machines (the
**receiver**). Both machines run entorhinal; each drives its own half. They
coordinate through the hub's `KV_residence` bucket: a move record tracks the
handoff and a Fonso residence claim identifies the holder. The data itself
goes through engram's session door as a sealed cut. Every module that keeps
Fonso data takes part through the `agent-data/v1` participant contract.
[moves.md](moves.md) is the operator guide.

Code: `crates/entorhinal-module/src/move_admission.rs` (starting a move),
`move_source.rs` and `move_receiver.rs` (the two halves), `move_driver.rs`
(scheduling and restart), `move_ops.rs` (status, abort, lid-close setting),
`participant_client.rs` and `participant_discovery.rs` (participants),
`hub_moves.rs` and `hub_residence/moves.rs` (hub coordination),
`door_client.rs` (engram's session door); `crates/entorhinal-core/src/move_record.rs`
(participant plan) and `move_store.rs` (the local checkpoint).

## 1. Vocabulary

| Term | Meaning |
|---|---|
| cut | One move, named by its `cut_id` (16 random bytes in lowercase hex). |
| move record | The `move.<cut_id>` key in `KV_residence`. Both machines watch it and update it by compare-and-swap. Its states are listed in section 2. |
| checkpoint | The local `agent_move` row on each machine: side, step, the saved plan, and any hold. |
| step | The local progress of one side (section 3). |
| claim | The hub's `residence.<agent>` key records the holder, its membership episode and the claim generation. The source transfers it to the receiver during the handoff. |
| participant | A module that provides `agent-data/v1` and declares the session reference kinds it holds data for. |
| boundary | The point after which a side can no longer abort: the receiver starting activation. |
| hold | A durable note on the checkpoint that stops the driver from retrying until something changes. |
| fork | Both machines changed the Fonso; the receiver holds instead of choosing a side. |

## 2. The move record

These are the allowed hub move record transitions and their writers
(`check_send` in `hub_moves.rs`). The local `claimed` checkpoint is not a
hub record state.

| From | To | Writer |
|---|---|---|
| (none) | `published` | source |
| `published` | `staged` | receiver |
| `staged` | `handing` | source |
| `handing` | `handed` | source |
| `handing` or `handed` | `activated` | receiver |
| `activated` | `released` | source |
| `published` | `aborted` | source or receiver |
| `staged` | `aborted` | source or receiver |
| `handing` or `handed` | `aborted` | receiver |

The hub reader checks the signed writer against the source or receiver for the
state and checks the transition against the pinned move plan. A watch may skip
intermediate revisions, so the reader checks reachability as well. A malformed
record or one written by the wrong machine is not acted on.

For a Fonso with catalog package pins, the immutable plan also includes
`pin_digest`, the digest reported by `catalog.agent_generation`. The source
captures it at admission and checks that the selection did not change before
committing the checkpoint. An empty pin set omits the field entirely, retaining
the original record bytes for older machines. Updated entorhinal decoders accept
records both with and without `pin_digest`.
Moving a Fonso with catalog pins requires **both machines to support catalog
moves**. The source checks the target's participant advertisement before
sealing. An older receiver with a strict record decoder may also fail to
recognize `pin_digest`. A lack of progress does not prove rejection. The
operator can abort before handoff, upgrade the target, and retry.

Each participant entry of the signed `node.<box>` advertisement carries the
optional `formats` field copied from that participant's `agent_data.describe`
reply: `writes` maps reference kinds to the formats the participant currently
writes, and `reads` lists the formats it can import. A participant that
declares no `formats` has none in its entry, so its bytes match older records.
A declaration beyond the record's limits (more than 32 `writes`, more than 64
`reads`, or a token that is not 1-128 printable ASCII characters without
spaces) is left out
of that participant's entry, with a warning naming the module, because readers
refuse a whole record holding one.

The node advertisement keeps the last participant description while a module
is `starting`, `restarting`, or still running but unable to answer. A module
not yet described in this process has no entry. An absent module or a module
in a terminal or unrecognized catalog state loses its entry. An unchanged
advertisement is not rewritten. The saved descriptions do not authorize live
routes: move discovery still uses only running registrations.

The advertised `engram_hub_cuts` flag also keeps its last running value while
Engram is `starting` or `restarting`. It is false without a prior running
value, or when Engram is absent or reports a terminal or unrecognized state.

The source copies `optional` from `agent_data.describe` into the immutable
participant plan. Each participant entry writes `optional: true` only when
opted in; absent or false means required. `skipped` is a sorted, unique list of
module IDs from the optional participants in that plan. It is omitted when
empty. The receiver first writes it on `staged` and carries it unchanged to
`handing`, `handed`, `activated`, an abort after `staged`, and `released`.
Neither `published` nor an abort
directly from `published` carries `skipped`.

Moves without optional participants retain their prior wire bytes. Both
machines must run an Entorhinal version that understands these members before
any participant sends `optional: true` (agent-data 0.3.2): older strict decoders
reject the new describe and move record members.

Test: `hub_move_reader_refuses_wrong_side_and_changed_agent_without_advancing`.

## 3. Local steps

Steps are closed. Source: `preparing` → `exported` → `sealed` → `published` →
`releasing` → `released`, or `aborted`. Receiver: `picked_up` → `imported` →
`staged` → `claimed` → `activating` → `activated` → `done` or `taken_over`, or
`aborted`. Terminal steps are `released`, `aborted`, `done` and `taken_over`.

| Side | Step | Work done to reach the next step |
|---|---|---|
| source | `preparing` | `agent_data.prepare` and `agent_data.export` on each participant in the saved plan. |
| source | `exported` | Seal the cut at engram's session door; `seal_sent` is saved before the call. |
| source | `sealed` | Publish `move.<cut_id>` as `published`. |
| source | `published` | Once the receiver stages the move, write `handing`, transfer residence by compare-and-swap, and write `handed` unless the receiver already advanced. Wait for `activated`. |
| source | `releasing` | After verifying the activated move, complete the door handoff, call `agent_data.release` on the non-skipped participants, then write `released`. |
| receiver | `picked_up` | Verify the watched move and its source claim, fetch the sealed cut through the session door, and call `agent_data.import` on the participants. |
| receiver | `imported` | Write `staged`. |
| receiver | `staged` | Wait for the source's handoff. When the move and residence confirm the transfer, save the local `claimed` checkpoint. |
| receiver | `claimed` | Re-check local writers, then save `activating` (the boundary). |
| receiver | `activating` | Accept the cut at the session door, call `agent_data.activate` on the non-skipped participants, then write `activated`. |
| receiver | `activated` | Finish when the record reads `released` (`done`) or the door reports takeover (`taken_over`). |

Each machine allows at most one open move per Fonso, whichever side it is on, and
at most four open moves in total.

Test: `hub_move_restarts_through_the_full_handoff`.

When Engram's manifest provides `engram-cut-owner/v1`, the source adds both
`agentId` and `claimEpoch` to `cut.seal` for moves and archives. The epoch is
the claim generation recorded in the source plan. The decision and owner are
saved before sending the seal, so a replay sends the original fields even if
the capability advertisement has changed. Without the capability, neither
field is sent.

## 4. Starting a move

`agent.move {agent_id, to, request_key}` is admitted as follows. A route opened
under an automation flow's scope is refused first (`flow_scope_not_admitted`).

| Caller | Rule |
|---|---|
| `Direct` (`ck agents move`) | The operator approves the exact move at Verify it's you. After approval the claim, the open-move slot, the project folder and idleness are checked again. |
| Paired desktop (`app`) or phone (`phone`) | The route must bind as `reserved:callosum` with a daemon-stamped federated scope for the device. Verify it's you runs on the asking route with the suffix `; on ‹computer›, asked from ‹device›`, followed by the same checks as for Direct. |
| The sole provider of `agent-orchestrator/v1` | Accepted without a local Verify it's you. That module relays moves the operator confirmed on the phone; entorhinal checks only that the caller is the resolved provider. |
| `reserved:engram` | Accepted only while this machine's lid-close setting is on (`caller_forbidden` otherwise). |

Anyone else gets `caller_forbidden`. Then, in order, and with nothing written
on refusal:

1. `invalid_request` for unknown fields or an empty `request_key`. A request
   key already used with the same `agent_id` and `to` returns the existing
   move without another prompt; the submitted target string, not today's name
   for it, identifies a resend.
2. `authority_not_cut_over`; `identity_log_disabled` (moves need the shared
   identity log).
3. `unknown_agent`; `gone`.
4. `hub_not_ready` if the hub backend is not selected or the residence watch
   is not installed. This is before reading the claim, prompting or saving a
   checkpoint, including for lid-close moves.
5. The Fonso's claim must be current, intact and held by this machine
   (`hub_not_ready`, `claim_integrity_failed`, `not_holder`).
6. `to` must identify a current member by display name or box id
   (`unknown_member`; `invalid_request` when the target is this machine).
7. `move_in_progress` when the Fonso already has an open move; `move_cap` at
   four open moves.
8. Participant discovery: every required participant must be available, and
   every carried session or data reference kind must be covered by a participant
   (`participant_unavailable`).
9. Receiver check, from the receiver's published node record. A required
   participant that is listed there with ref kinds, but without one the Fonso
   has, refuses `participant_unavailable` with
   `detail: {module, ref_kind, receiver: true}`. Then, for each planned
   participant and ref kind, compare its live `describe.formats.writes` with
   that module's `formats.reads` on the receiver's published node record. If the receiver declares formats for that module but
   cannot read the declared write format, refuse before `prepare` with
   `receiver_format_unsupported` and `detail: {module, ref_kind, format}`.
   A Fonso with data references needs a receiver whose entorhinal lists
   `session-bindings/v3` under `reads`, and refuses the same way without it.
   A missing or stale node record or an undeclared format leaves compatibility
   unconfirmed, not verified. The move can still start, and the receiver's
   `import` checks whether it can read the data.
10. Project / workspace folder: a Fonso with a non-rootless project needs a
    folder for it on the receiver. A workspace head needs a folder for its
    workspace. Computers share which projects and workspaces they have folders
    for in the identity log (`folder_presence.set`). If the receiver is known
    to lack the folder, refuse before confirmation or freezing:
    - `project_not_checked_out`, with
      `detail: {project_id, project_name, peer, peer_name}`. The message names
      the Fonso, project and computer, and the command to run there:
      `ck projects add-root <project_id> <folder>`.
    - `workspace_not_checked_out`, with
      `detail: {workspace_id, workspace_name, peer, peer_name}`. The message
      names the Fonso, workspace and computer, and the command to run there:
      `ck workspaces root <workspace_id> <folder>`.

    Both checks run again after Verify it's you. Computers publish their
    folders only while every current member lists `folder_presence.set` in its
    node record, so a missing folder row proves nothing if any member,
    including the receiver, does not list it. Admission skips the check in
    that case; the receiver can still abort with `project_not_checked_out` if
    it lacks a required project folder.
11. Idle: every carried session must read `gone` in session liveness, or `idle`
   when the session's recorded runner is itself a participant in this move
   holding that reference (its `prepare` refuses while a turn runs and freezes
   the session before answering). A host that is not a participant, such as an
   OpenCode or Pi process, could keep writing during the move, so its sessions
   must be closed. Every participant must also report the Fonso idle.
   Otherwise `agent_busy`, with `detail.refs` listing each reference and
   reason (`session_active`, `liveness_unknown`, a participant's reason code,
   or `busy_unknown`). If a participant includes a `detail` object in its
   busy reply for a reference, entorhinal copies it unchanged into that
   reference's entry under `detail`. The key is omitted when the participant
   does not send it. Data references have no session liveness: only the
   participant that holds one is asked whether it is busy.
12. The checkpoint is inserted at `preparing` in one transaction that re-checks
   the slot and cap and fences new session registrations for the Fonso
   (`agent_moving` in [session-liveness-contract.md](session-liveness-contract.md)).
   A session or data reference set that changed since the checks refuses
   `agent_busy`.

The reply is `{cut_id, step}`.

Tests: `hub_move_admission_routes_agent_ref_and_replays_key`,
`hub_move_admission_idle_session_requires_its_freezing_runner`,
`plain_move_format_mismatch_refuses_before_freeze`,
`plain_move_format_matching_or_undeclared_proceeds`,
`data_refs_unsupported_receiver_refuses_before_anyone_is_asked`,
`move_without_a_project_folder_on_the_target_refuses_before_confirmation`,
`move_proceeds_unless_the_target_is_known_to_lack_the_project_folder`,
`move_refuses_when_the_target_folder_is_removed_during_confirmation`.

## 5. Crash and retry

1. **Durable first.** Every step, the participant plan and every body that
   will be compared-and-swapped are saved in the checkpoint before the call
   that depends on them. A restart resumes from the saved step using the saved
   plan, never a fresh participant discovery.
2. **The driver.** Open moves run on a driver task that wakes on local move
   changes and hub watch changes. A remote call never holds a store handle
   or the shared-log writer.
3. **Unknown outcomes.** When a participant or door call's outcome is unknown,
   the client asks for the cut's status and then resends the identical
   request. A participant's reply for a cut is durable, so a resend returns the
   first reply. A still-unknown outcome is left to the driver's backoff.
   A participant response exactly `{"outcome":"cancelled"}` is handled as an unknown outcome.
4. **Compare-and-swap settles once.** A lost reply to a record or claim write
   is settled by reading what landed, so a crash on either side of the claim
   take never takes the claim twice and never strands it.
5. **Refusals.** Each participant or door refusal maps to an action for the
   driver. A retryable refusal (for example, an unavailable session door)
   is saved as a hold carrying its code and retried with
   backoff. Before the receiver's activation boundary, a refusal that cannot be retried, including
   an unknown code, aborts the move with a named reason such as
   `door_refused`. A refusal code the contract does not allow for that
   operation is a contract violation and is never retried. An import digest
   mismatch aborts the move.
   The receiver retries `cut.takeover` on `receiver_disk_full`, whether the call is refused or the job reports failure.

   After `cut.status` reports the cut `taken`, a participant can still refuse
   `diverged` or `import` with `cut_not_ready`, or pass on the door's
   `cut_import_pending`. The driver retries these refusals with backoff for 15
   minutes; the first one at or after that deadline ends the wait:

   - A move aborts with `participant_refused`, which unfreezes the Fonso on the
     source, and a restore fails with the refusal's code, leaving its archive in
     place. Both details name the `module_id`, `op` and `code`.
   - A late import (§13.2) keeps its data waiting and reads `import_failed`.

   The wait starts at the first such refusal. It ends when that call succeeds,
   a `diverged` or `import` call fails for a different reason, or the step
   advances. Moves and restores save the start in the checkpoint, so a restart
   doesn't extend the wait. Downloading the cut (`cut.takeover`) never counts.
   Once the receiver is past its abort boundary, these refusals never abort the
   move or restore.
6. **Task failure.** A move task that panics records a hold with code
   `move_task_failed` and is driven again after a backoff that doubles from one
    second up to five minutes.
7. **Cut reservations.** The receiver records a pending `cut.release {cutId}`
   in the same local transaction as `activated`. The source records one when
   it finishes `aborted` after sending `cut.abort`; an abort before any cut was
   sealed has nothing to release. This metadata lives only in the move row's
   `plan._cut_release`, never in the shared move record or identity journal.
   An independent task sends the request over engram's `session-door` as
   `reserved:entorhinal`, without holding a store handle or write lock across
   the call. It starts and stops with the move driver, including store shutdown.
   Neither a pending nor a stopped release holds a move open or prevents another
   move. A lost reply resends the same idempotent request.
   `published` and `aborted` outcomes finish cleanup, including when
   `reservationDropped` is false (another commit still lists the cut).
   `invalid_request`, `caller_forbidden` and `cut_release_unknown` stop cleanup
   with that code and one log entry. Temporary door outages and inactive door
   leases retry from one second, doubling to five minutes.
   `plane_version_unsupported` means the door does not yet support removing
   the cut's storage reservation. It retries at most every six hours without
   an error log. Attempts and deadlines survive restart; a crash during
   an unanswered call conservatively keeps its six-hour deadline.
   `agent.move_status` and `agent.moves` include `cut_release` only when it
   exists: `pending`, `released` with `outcome` and `reservationDropped`, or
   `stopped` with `code`. Health reads atomic `cutReleasesPending`,
   `cutReleasesReleased` and `cutReleasesStopped`; the latter two count
   completions in the current process.
8. **Changed source chats after activation.** A refusal from `cut.handoff`
   with `cut_end_mismatch`, `cut_digest_mismatch`, or `cut_pending_handoff`
   does not reverse residence or activation. The source records the decision
   to keep its copy, aborts only the Engram cut, releases that cut, and
   releases the non-skipped participants as usual before writing `released`.
   The checkpoint records which door call comes next so retries never go
   back to handoff. Other refusal codes still retry at `releasing`.

   If `cut.release` refuses an already written archive with one of those same
   codes, the source never aborts its cut: abort would delete the archive.
   When Engram advertises `engram-cut-owner/v1` the source records the
   decision, retries with `cut.release {cutId, keepCopy: true}`, and ends as
   archived. Without the capability it keeps retrying the original release.
   The terminal move or archive status carries `kept_chat_copy: {message}` on
   the source computer only. The message names the Fonso and explains why its
   chats were also kept here. Normal completions omit the field.

Tests: `hub_move_restarts_through_the_full_handoff`,
`hub_move_prepare_refusals_retry_or_abort`,
`hub_move_handed_abort_returns_residence_even_with_a_lost_reply`,
`participant_contract_violations_are_never_retryable_by_code`,
`panicked_cut_releases_owner_records_hold_and_redrives_after_backoff`,
`hub_move_cut_not_ready_aborts_after_fifteen_minutes`,
`hub_move_cut_deadline_ignores_takeover_and_other_refusals`,
`hub_move_cut_import_pending_after_the_claim_never_aborts`,
`restore_driver_cut_not_ready_aborts_after_fifteen_minutes`,
`a_late_import_whose_cut_stays_unreadable_fails_after_fifteen_minutes`.

## 6. Aborting

`agent.move_abort {cut_id, request_key}` asks this machine's side of the move to
stop and undo its work. Either machine can ask, within the limits below.

1. **Who.** `Direct`, a paired desktop or a paired phone after Verify it's you,
   or the orchestrator without it. A new paired-device abort confirms on the
   asking route, naming the computer and the asking device as for `agent.move`.
   A route opened under an automation flow's scope is refused. Other callers
   get `caller_forbidden`.
   `unknown_move` means this machine has no move with that `cut_id`.
2. **Until when.** Only before the side's boundary: source steps up to
   `published`, receiver steps up to `claimed`. Later steps refuse
   `invalid_state` and write nothing. An abort request and the receiver's
   `activating` checkpoint are decided in one transaction, so exactly one wins.
3. **Source limits.** The source can abort before publication, or while the
   hub record is `published` or `staged`. Once handoff starts at `handing`,
   the source's request is cleared with detail `invalid_state` ("the receiver
   must abort"), and the source keeps the Fonso frozen.
4. **Cleanup.** Aborting writes `aborted` to the record where one exists,
   returns residence if it was transferred to the receiver, aborts a sealed
   door cut, and calls `agent_data.abort` on the participants that took part.
   This unfreezes the Fonso on the source.
   When a cleanup call is refused, the next attempt waits 1 second, doubling
   to 5 minutes; the wait is saved in the checkpoint, so a restart keeps it,
   and reaching a new step clears it.
5. **Repeats.** Aborting an `aborted` move, or one whose abort is already in
   progress, returns its status without prompting.

Tests: `hub_move_activation_boundary_retries_without_abort`,
`hub_move_receiver_abort_fences_a_held_handing_cas_after_source_restart`,
`hub_move_handed_abort_returns_residence_even_with_a_lost_reply`.

## 7. Holds

A hold is saved on the checkpoint and reported in the move's status. The
driver stops retrying a held move until something changes.

Before import, a participant's `diverged` answer of `unknown` or `advanced`
blocks the move and causes an abort. Either answer may include an optional
human-readable `reason`. Entorhinal stores and displays it with the participant
and ref; it never interprets the text. An absent reason stays absent, and a
malformed reason remains a participant contract violation.

An `agent_data.import` refusal with `local_advanced` aborts the move with
`reason: "diverged"`, `detail.state: "advanced"`, and `detail.reason` set to
the participant's trimmed refusal message or a plain-language fallback if the
message is blank or absent. `detail.ref` is omitted if the refusal names no ref
and the import call did not carry exactly one ref.

`diverged` asks whether importing would lose a local write. A participant may
answer `at_cut` when every local write since the cut survives `import` and
`activate` unchanged by construction, for the exact data it holds. A store that
only merges (a union that never removes or rewrites a local entry) qualifies
even when the destination gained entries the cut lacks. It answers `advanced`
when import would replace, delete or reorder anything local, and `unknown` when
it cannot read its local state.

| Status | When | What clears it |
|---|---|---|
| `abort_stuck` | A participant refused `agent_data.abort` with an operator-retry action. The source Fonso stays frozen. | An operator retry (`ck agents move-abort <cut_id>` again, `Direct` only, after Verify it's you), which retries once; or one fresh attempt after the driver restarts. A second refusal holds again. |
| `held_as_fork` | At the receiver, a participant refused activation terminally, or broke its contract during activation. The receiver stays at `activating` and keeps the claim. | Operator repair. entorhinal does not retry and does not return the claim. |
| `contract_violation` | A participant replied outside its contract at another step. | Operator repair. |

A receiver does not advance when the hub move and residence do not prove the
expected handoff. A cut already accepted at the door during an abort can
also hold as a fork.

Tests: `hub_move_activation_failures_hold_the_fork_across_restart`,
`hub_move_cut_accepted_during_abort_holds_the_fork`.

## 8. Guarantees

Guaranteed:

- After the receiver saves `activating`, the move always completes or holds;
  it never aborts.
- The source transfers the claim at most once per move. A receiver that
  aborts after the transfer returns it.
- The source releases participants only after reading an `activated` record
  written by the receiver for the plan it published. It never releases an
  optional participant named in `skipped`. That participant's data stays on the
  source, so a later move can still carry it: back to the source, or onward once
  the receiver runs that participant.
- A move never chooses between two divergent copies; it holds as a fork.

Not guaranteed:

- That a participant enforces the freeze on the source. A participant that
  cannot block writes reports it, and the move carries a
  `release_not_enforced` warning: anything written on the old machine after that
  point becomes a fork.
- That a move finishes while the hub, the session door, the other machine or a participant is
  unreachable. Transient failures are retried with a backoff that grows to
  five minutes; refusals that cannot be retried before the activation boundary
  abort the move.

## 9. Status and the lid-close setting

`agent.move_status {cut_id}` and `agent.moves` are available to paired desktops
and phones. They read local checkpoints only and never contact the hub, the
session door or a participant. `agent.moves` lists open moves, oldest first,
then the 32 most recently finished. Each source entry includes `request_key`.
Each entry shows `cut_id`,
`agent_id`, `side`, `peer` and `peer_name`, `step`, `reason`, `detail`,
`hold`, `attempts` and timestamps, plus `warnings`, `diagnostics` and a
`status` with `message` when a hold applies. Saved plans and claim bodies are
not shown. A participant's optional `diverged` explanation appears in `detail`
next to its `module_id`, `ref` and state, and is also included in `agent.where`
while the move is open or in its move diagnostics after completion.
Each entry also shows the agent's current local `waiting_modules` when
nonempty (see [Waiting modules](#13-waiting-modules)). These are not a record
of what was waiting when that checkpoint was written.

On the receiver, an `agent_data.import` reply item may carry `dropped`, a map
from participant-defined reasons to counts of entries the participant dropped
while importing (agent-data 0.2.4). The receiver keeps each participant's
drops in its machine-local checkpoint, in the same saved plan as the rest of
its progress, before it moves on. A later reply from the same participant for
the cut, such as the one recovered after a lost reply or a restart, replaces
that participant's drops instead of adding to them. While any are recorded,
and the move has not aborted, `agent.move_status` and `agent.moves` include
`losses`: one `{participant, session_ref, reason, count}` entry per reason,
sorted by participant, then `session_ref` (the item's `sessionRef`), then
reason. Reasons and counts are shown as given; entorhinal never branches on a
reason. These import drops are not written to the shared move record, so only
the receiving machine shows them. A `dropped` map that breaks the
contract's rules (empty, more than 16 reasons, a reason outside
`[a-z][a-z0-9_]{0,63}`, or a count outside 1 to 2^53 - 1) is an invalid reply:
the receiver records a `contract_violation` naming the broken rule and stops
the step, as it does for an out-of-contract refusal code.

On both machines, each sealed stream of a skipped optional participant adds a
loss using the same entry shape, with reason `optional_participant_absent`,
count `1`, `source` (the source machine's author ID), and `source_name` if its
display name is known. Only the participant IDs are shared in `skipped`; both
machines record the losses in their local checkpoints. An optional participant
that sealed no items is still skipped but adds no loss. A move without losses
has no `losses` key, and aborted moves show no losses.

`agent.set_lid_close_moves {enabled, request_key}` is `Direct` only
(`caller_forbidden` otherwise) and asks for Verify it's you when the value changes.
It defaults to off and is local to the machine.

Tests: `moves_view_orders_open_first_and_limits_finished_to_latest_32`,
`served_move_controls_admit_confirm_and_bypass_shared_writer`,
`move_controls_presence_failure_and_aborted_noop_preserve_state`,
`hub_move_basal_import_drops_reach_move_status`,
`import_drop_vectors_decode_and_reject_broken_maps_naming_the_rule`.

## 10. Catalog package closures

Catalog pins are shared `catalog.pin` identity-log entries; a move does not copy
them. For a nonempty selection the saved participant plan contains one synthetic
`package-closure` ref, whose `ref` is the Fonso ID. Entorhinal handles the package
blob export and import for this ref. It is not
a session binding and never enters session liveness. An unpinned Fonso with no
session bindings does not include this participant, even if daemon discovery
finds entorhinal advertising `agent-data/v1`: there is nothing for it to carry.
An unpinned Fonso with session bindings includes it for its `session-bindings`
ref only (section 11).

Before divergence checks or import, the receiver compares its own pin digest
with the plan's digest. On a difference it catches up the identity log once and
compares again. A persistent difference aborts with `pin_digest_mismatch`, naming
`source_pin_digest` and `receiver_pin_digest`. The receiver checks local publisher
trust before staging and repeats its preflight before taking the claim. Missing
trust aborts with `trust_missing`, listing publisher scopes and key fingerprints;
it also refuses moves initiated automatically when the source machine's lid closes,
rather than parking them until trust changes. Trust keys on the target with
`ck packages publisher trust <fingerprint> --agent <agent_id>` and retry.
These are move abort reasons, not new participant refusal codes.

Publisher grants and source approvals never travel. Non-CortexKit publishers
need a live target-local install grant for that Fonso whose capability ceiling
covers the package. The receiver calls the normal install `coverage()` policy
on the staged manifests, including its scripts and live-Fonso rules, and checks
again from verified local blobs before taking the claim. Refusals name each
publisher, package and missing permission. CortexKit certification is verified
against `catalog_trust::CORTEXKIT_ROOT`, and its key window must cover the
authenticated package publication time. When no registry is mapped, a persisted
starter-bundle proof can supply this certification and initial status. The scope
name alone never grants trust, and certification is carried into the prepared
generation rather than inferred from the package name.

For every mapped pinned scope, preflight refreshes authenticated status before
import, generation approval and claim take. Revoked and tombstoned versions
refuse with `trust_missing`. Unknown status or an unreachable registry holds the
move for retry (`trust_unavailable`), never aborts it or authorizes activation.

Entorhinal exports an immutable snapshot of the pinned content-store blobs on
its `reserved:entorhinal` session-door stream. Each cut has a new, deterministic
session container derived from the Fonso ID and cut ID, so a later move cannot
reuse a container fenced by an earlier handoff. Prepare durably saves the
snapshot, admits it, and checks cloud coverage; export confirms coverage before
the driver seals the cut. Lease and offline errors are retryable participant
refusals. If the reply to a `session.admit` call (which hands a chunk of the
stream to the session door) is lost, the participant asks the door how much it
already holds and resends only the rest, never duplicating bytes.

The opaque stream format is `package-closure/v1`: ASCII
`ck-package-closure/v1\n`, a big-endian u32 blob count, then ascending unique
raw SHA-256 digests (32 bytes), each followed by a big-endian u64 byte length and
the raw blob bytes. There are no pins, permissions or generation IDs in it.
The blobs are the pinned packages' manifests and archives: each frame's digest is
a pin's `manifest_sha256` or `archive_sha256`, and the source writes each distinct
digest once. Each admission carries at most 1,048,576 raw bytes, the engram
session service's per-call limit, and a blob may span admissions. The receiver hashes
the stream incrementally, checks its sealed cut digest, then verifies every
frame in bounded staging files before publishing any blob. Bad magic/count,
nonascending or duplicate digests, blobs over 10 MiB, hash mismatches, trailing
bytes, or a digest set different from the local pinned closure refuse the
existing `digest_mismatch` code. The verified, authorized blobs are published
before consumer checks so consumers can read both digests. Only successful checks
allow generation approval; successful prefetch and a final preflight mark it
`ready`. Aborting before activation removes its eligibility for activation but
does not change shared pins or local publisher grants.

Participant checkpoints live under `catalog/move-checkpoints`, separately from
the payloads under `catalog/moves`. An abort is durable even when import never
started, without staging any package bytes. `agent_data.status` returns `none`
when this participant has no checkpoint for the requested cut;
a fresh participant instance still reports an aborted cut as `aborted` and
refuses to import it again. Internal storage errors are retryable participant
refusals, not private catalog refusal codes.

Each catalog participant request and receiver preflight has a 30-second total
deadline. Local generation writes and aborts allow at most one second for mutex
admission; no move mutex or store handle is held across network I/O. Transfers
are admitted per cut, while status and abort bypass transfer admission. Deadline
or admission refusals are retryable; an aborted checkpoint cannot
be overwritten by a late transfer completion.

## 11. Session bindings

A binding row (`session_binding`) and its network history (`session_network`)
are machine-local. Only head bindings with `ended_at_ms IS NULL` at admission
enter the participant ref set as `(ref_kind, ref)`. That set is fixed for the
whole move: ending a session afterwards does not remove its ref. Delegated
bindings, open or finished, stay bound on the origin computer with their runner
sessions and network history: neither refs nor metadata for them travel. Their
liveness and number do not affect admission, its transactional session-set
recheck, or the 256-ref cap. An omitted session role means head. Finished head
bindings never enter participant prepare, export, import, activate, release
or abort calls; only their metadata travels in entorhinal's own stream.
Admission refuses more than 256 live session refs as `live_ref_cap`, with detail
`{live_refs, cap: 256}`, before recording a move or contacting participants.
Admission-generated refs, including the Fonso ref described below, do not count toward
this session limit.
The agent-data wire contract also limits each participant's routed ref set to
256 refs. Admission checks the largest routed set after describe and before
busy or state-changing participant calls. Exceeding it refuses `live_ref_cap`
with `{live_refs, cap: 256, module_id, participant_refs}`. Thus a participant
declaring both `agent` and a session kind can carry at most 255 session refs
alongside the Fonso ref; separate agent-only and session-only participants can
carry the Fonso ref and all 256 live session refs.
When the Fonso has at
least one binding and discovery lists entorhinal, the saved participant plan
gives entorhinal one more synthetic ref, `session-bindings`, whose `ref` is the
Fonso ID, beside `package-closure` when the Fonso also has pins. Entorhinal's
`agent_data.describe` lists both ref kinds and both stores
(`package-closure/v1`, `session-bindings/v1`). A request naming only the
package closure is answered exactly as before; one naming both is split and
the two answers joined in ref order. A Fonso with no bindings and no pins
moves with the same participants as before and opens no stream of its own.

Admission describes each available participant once. If at least one declares
`agent` in `ref_kinds`, the move also includes exactly one
`{"ref_kind":"agent","ref":"<agent_id>"}` for the moving Fonso. Normal
routing sends it to every participant declaring that kind, alongside any
session refs that participant declares. No declarer means no Fonso ref: the
ref sets, saved plan, move record and wire requests remain unchanged.
Entorhinal's own participant does not declare `agent`; it continues to carry
only package closures and session bindings. The Fonso ref is frozen with the
other refs for every step, including a move back. It obeys the same receiver
set-matching and absent-participant rules. A participant is absent only when it
is neither configured in the receiver's supervisor nor registered in its
catalog; a configured-but-disabled or warming module is not absent and still
holds the move until it is ready. An absent optional participant is skipped
even if it has items. An absent required participant is skipped if it has no
planned refs, or if the sealed cut manifest contains no item with its
`reserved:<module_id>` stream, even when it was routed the Fonso ref. The
receiver reads engram's authenticated `cut.read` manifest for these stream
checks and requires its author to match the move's source; an unreadable
manifest or author mismatch holds without deciding a skip. An absent required
participant with planned refs and sealed items still stops the move with
`participant_unavailable` and `absent: true`.
Required no-items skips remain receiver-local, and the source releases those
participants as usual. A present optional participant follows the normal
participant protocol, including release.
The receiver persists the skipped set once and reuses it through import,
activation, abort cleanup and restarts, including when an abort arrives before
preconditions run.

**Source.** Admission inserts the source checkpoint in the transaction that
fences new registrations for the Fonso (section 4). `prepare` then reads every
binding of the Fonso, ended ones included, with its whole history, in one
read snapshot that must still show that open source move and whose bindings
must contain every frozen binding ref and no additional live binding
(`invalid_state` otherwise). Finished rows outside that set are marked with
`held_on`: their existing holder, or the source's machine ID recorded by the
store-origin guard, never the source's claim author. An unknown store origin
refuses export rather than guessing a location. Setting a
session's network value or ending a session is not fenced: a change made after
`prepare` stays on the source and does not travel. The stream is written once
per cut and saved under `session-moves/<cut_id>/` in the store folder, so a
repeated `prepare` returns the same item.

The checkpoint that records the source's `released` or `taken_over` step (`done` for an
archive's source) also stamps `ended_at_ms`, with that checkpoint's time, on
the frozen binding refs that are still open here, in the same transaction.
Only head bindings are frozen, so delegated work stays open on the computer
that launched it. This computer no longer serves those sessions, so
`agent.sessions` with `open: true` stops listing them and
`agent.sessions_watch` reports the change. A binding that already ended keeps
its first end time, and an aborted move ends nothing.

**Stream.** Format `session-bindings/v1` when all data travels as refs, or
`session-bindings/v2` when finished metadata names a data holder, on the `reserved:entorhinal`
session-door stream, in its own session container
`sha256("session-bindings:<agent_id>:<cut_id>")[..32]`, so each cut has a new
one. The bytes are the line `ck-session-bindings/v1`, a JSON header line
`{"agent_id","count"}`, then one JSON line per binding in strictly ascending
`(ref_kind, ref)`: `ref_kind`, `ref`, `runner`, `harness`, `session_id`,
`project_root`, `registered_by`, `registered_at_ms`, `ended_at_ms` and
`network_history` (`[{network, since_ms}]`, oldest first, exactly as stored).
Version 2 uses first line `ck-session-bindings/v2` and adds optional `held_on`
to finished metadata rows; only ended rows may name a nonempty holder.
Older readers reject its version as `incompatible_version` before taking the
claim, rather than silently installing reopenable metadata. New readers also
accept v1. Without finished metadata, all package and session stream bytes
remain identical; absent `held_on` is omitted, not serialized as null.
Caps: 16,384 bindings, 1 MiB per line, 64 MiB per stream; a source over a cap
refuses `not_exportable`. Admission and reads go in calls of at most
1,048,576 raw bytes, like the package closure. About 1,300 bindings with short
histories encode to about 530 KiB, one call; a binding with the full 1,024-entry
history is about 47 KiB.

**Receiver.** `import` reads the stream back, hashing it, and refuses
`digest_mismatch` unless it matches the sealed cut digest, then decodes every
line strictly (unknown fields, a bad value, unsorted refs, a history out of
time order or trailing bytes refuse `digest_mismatch`). A first line naming
another `session-bindings` version refuses `incompatible_version` with
`{found, required}`, which aborts the move with that reason. After import, and
before the claim is taken, the driver checks that every carried row is either
one of the move's frozen binding refs or finished metadata with `held_on`;
one that is neither holds the move as a
`contract_violation`. `activate` rechecks the kept bytes' digest
(`digest_mismatch` holds as a fork).

The rows are installed in the transaction that records `activated`, in place
of the placeholders written before rows were carried:

- A binding this machine already has, with the same `(ref_kind, ref)`, keeps its
  own row and history; the carried copy is skipped. The exception is a live
  ref whose local row has ended, for example when this machine stamped it at
  an earlier release: it was still open on the source when the move froze the
  Fonso, so the local row is reopened (`ended_at_ms` and `held_on` cleared),
  with its own history.
- A live-at-admission carried row whose `(harness, session_id)` or `(runner, session_id)` is held
  by another binding here is installed as a placeholder (no host session,
  runner or end time, `registered_by` `move`), still with its carried history.
  The move goes on; the count is logged once and kept in
  `sessionBindingsPlaceholders`.
- A finished metadata row with a colliding host or runner key is skipped,
  never replaced by a placeholder. Its local owner and history stay untouched.
  The activation result counts and names each skip and its local owner; the
  receiver logs that collision list once per move.
- Any other carried row is installed as it was, and its history verbatim:
  `since_ms` values are the source machine's clock, like the times of the content
  they are compared with.
- A move ref with no carried row gets a placeholder, as before.
- Any other open head binding of the Fonso on this machine is ended: it was left
  here when the Fonso moved away and is not live in this move. A carried
  finished copy of the same ref supplies its `ended_at_ms` and `held_on`
  (cleared when it names this machine); otherwise it ends at activation.

After activation the Fonso's open head bindings here are exactly the move's
live refs. Every binding row these rules change reaches `agent.sessions_watch`.

The receiver stores a finished row's incoming `held_on`, clearing it to null
when it equals the receiver's store-origin machine ID. A→B→C therefore keeps
the original holder A; returning to A clears the marker. Locally registered
rows always start with null. When a delegated binding has been ended for more
than 365 days and its Fonso has no open move, pruning also removes
held-elsewhere metadata and its network-history rows, never participant data
and never by calling a participant. Head bindings do not expire.

A moved Fonso's finished sessions are listed on the new machine, marked as held
on the source machine (or the earlier machine that still holds their data), and cannot
be opened on the new machine until a backfill. `agent.sessions`,
`agent.session_for_runner` and `agent.session_for_ref` include `heldOn` only
when non-null. `agent.register_session`, including re-keying, refuses these
rows as `session_on_other_machine`, with detail `{machine_id}`, without writes.

**Older receivers.** A machine whose entorhinal does not describe
`session-bindings` refuses the move in its preconditions
(`receiver_precondition`, detail `participant_unavailable` with that
`ref_kind`), before any import, claim or binding write. A receiver on this
release then skips the abort call to such a participant, which was never
called for the cut. A receiver on an earlier release does not: its own
entorhinal refuses that abort `invalid_request`, and the receiver resends it
without backoff, so its move stays open until the machine is upgraded. After the
upgrade its entorhinal accepts the abort and the move finishes aborting.

Tests: `export_reads_every_binding_with_its_history_under_the_open_source_move`,
`activation_installs_carried_rows_and_history_verbatim`,
`activation_keeps_an_existing_local_binding_and_its_history`,
`activation_downgrades_a_colliding_row_to_a_placeholder_and_still_activates`,
`source_release_ends_the_heads_that_left_and_notifies_session_watches`,
`source_taken_over_ends_the_heads_that_left_like_a_release`,
`move_back_ends_heads_left_open_here_and_keeps_only_the_carried_live_head_open`,
`round_trip_ends_the_head_on_each_source_and_reopens_it_where_it_returns`,
`archive_ends_the_heads_and_restoring_it_reopens_them`,
`data_refs_move_between_computers_without_becoming_sessions`,
`sessions_watch_open_drops_heads_that_moved_away_and_shows_only_the_returning_head`,
`session_bindings_stream_golden_round_trip`.

### 11.1 Data references

A data reference `(ref_kind, ref)` names a piece of a Fonso's data that no
session runs, such as a sealed part of a chat's older messages. The orchestrator
sets the whole set with `agent.set_data_refs`
([module surface](module-surface.md#sessions-claims-and-roles)). The rows live in
`agent_data_ref`, never in `session_binding`, so they appear in no session list
and no liveness check.

Moves and archives plan them beside the live session refs, and both count
toward the 256 cap. Every participant that declares the kind gets them in each
call. `agent.move_refs` returns them too.

When the set is not empty, entorhinal's stream uses `session-bindings/v3`: first
line `ck-session-bindings/v3`, header `{"agent_id","count","data_refs_count"}`,
the binding lines as in v2, then one `{"ref_kind","ref"}` line per data
reference in strictly ascending order. Without data references the bytes stay
v1 or v2. `describe` lists v3 only under `reads`, so an older receiver still
takes every Fonso without data references.

After import and before the claim, the receiver checks that each data
reference is one the move names and is not also a session, and that every other
ref of the move has its binding. Anything else holds the move as a
`contract_violation`. Activation replaces the Fonso's data references on the
receiver in the same transaction as the bindings, and never binds one as a
session or a placeholder. The source clears its own when it records `released`,
`taken_over` or, for an archive, `done`. An aborted move keeps them.

**The rest of the cut.** A participant whose `describe.features` lists
`prepare_others` gets `others` on `prepare`, for moves and archives: every
session and data reference of the cut that is not in its own `refs`, carried
ones included, sorted. It is sent even when empty. The `agent`,
`package-closure` and `session-bindings` refs are left out. No other
participant and no other operation gets it. The saved plan's local
`prepare_others` lists these modules, so a restarted source repeats the same
request; the shared move record doesn't have it.

**Receiver formats.** A participant whose `describe.features` lists
`prepare_receiver_reads` gets `receiver_reads` on `prepare` when the matching
participant has advertised formats. A move uses the destination node's
`formats.reads`; an archive uses the local participant's valid `formats.reads`.
An advertised empty list is sent as `[]`. The source saves these lists at
admission and reuses them on retry without publishing them to the hub.

Samples: [agent-data-refs-v1](../test-vectors/agent-data-refs-v1/README.md).

Tests: `data_refs_export_with_the_bindings_and_leave_when_the_source_releases`,
`data_refs_activation_replaces_the_set_and_never_binds_a_session`,
`data_refs_archive_and_restore_on_another_computer`,
`data_refs_unknown_prepare_repeats_the_same_others_before_the_abort`,
`session_bindings_stream_v3_carries_data_refs_after_the_bindings`.

## 12. Archive and restore

An archive keeps the Fonso's identity but replaces its computer residence with
an engram archive file. `agent.archive` runs on the current holder. It waits
for the Fonso to be idle, freezes and exports its participants, and seals the
cut with a restore plan. Each planned ref kind must have a declared write
format. A participant may prepare items in that format or one it declares it
can read, but all items of the same ref kind must use the same format. Otherwise
the archive fails with `archive_format_unconfirmed`. Entorhinal prepares last
so its sealed restore plan and the archive label name the confirmed formats.
Entorhinal writes `session-bindings/v2` for archives, or v3 when the Fonso has data
references, and the plan names the one written. It reads v1, v2 and v3; ordinary
moves still write v1 when no binding names a data holder. The package closure
uses `package-closure/v1` for both. After engram
confirms the file is written, the source compares and swaps the residence to
the archived holder and only then releases the source participants.

`agent.restore` runs on the intended holder and requires that the requested
file is still the Fonso's archived residence. It opens a distinct restore cut,
verifies the sealed plan, and checks live participant support for the plan's
ref kinds and formats before importing. A missing or incompatible required
participant stops the restore; an incompatible optional participant is skipped.
A carried participant is the exception: its data can wait again (§13.3).
Once imports are staged, the receiver checks the local Fonso row again in the
transaction that saves the first residence write intent. If a retirement has
already been applied, the restore aborts with the same `gone` detail as at
admission and sends `abort` to clean up the staged imports. Otherwise the
receiver compares and swaps the archived residence to a claim for itself,
then activates the imports. Once the intent is saved, a retirement does not
interrupt the claim or activation. Two receivers racing for the same archive
cannot both claim it.

Both operations return a local `{cut_id}`. Status, watch and cancel
are listed in the [module surface](module-surface.md#archive-and-restore).
Cancellation is allowed before the residence write intent is saved. After
that, the driver must settle the write before completing or undoing the cut.
Each join or rejoin starts a distinct membership episode for that computer.
After the episode changes, the driver will not send the old intent. If a
leader read still shows the unchanged predecessor, restore can checkpoint a
claim for the new episode. Archive instead fails with `membership_changed`:
the new episode does not own the original computer claim. A matching landed
write lets the cut continue; an inconclusive read leaves the cut on hold.
If the door cannot report the outcome of an accepted archive save, the source
keeps polling and reports a `writing` state with `hold: {op, code}`. The cut
can still be cancelled until the residence write intent is saved.
An optional `protection: {ticket}` is for the engram file operation, not a
location credential; it is not returned in progress or refusal diagnostics.
`agent.archive_targets` is available to paired desktops and phones. It advises
from cached member records on targets for a live or archived Fonso; it does not
authorize a move or replace a restore's live checks.

Read the [hub contract](hub-log-contract.md#what-is-shared) before writing an
archive or restore claim on a mixed-version fleet.

## 13. Waiting modules

In the move-carry design (§7.2, “While a module waits”), waiting means data
is already on the receiver but has not been imported and activated by its
module. While waiting, the module must not treat that Fonso as having no data.
Only `waiting: false` clears this gate; a refusal or unavailable read counts
as waiting. For a late import, check for `waiting: true`
and the exact `cut_id` in the import request. Cut IDs are opaque and unordered.

`agent.waiting_for` reads the calling module's own committed row without
waiting for the move slot or writer. Entorhinal itself never waits. For Fonsos
held here, `agent.where` and `agent.where_many` include the same
`waiting_modules: [{module, since_ms, reason, detail?}]` as `agent.moves` and
`agent.move_status`. The list is sorted by `module` and omitted when empty.
`since_ms` is when the waiting row was created and does not change with the
reason. The list does not change the Fonso's holder or epoch.

- `not_installed`: the module is not installed here.
- `format_unreadable`: the module is installed but cannot read the stored format.
- `import_failed`: the import was refused. Only this reason includes `detail`,
  with the participant's refusal `{code, message?}`.

Waiting rows are local to the receiving machine and are not journaled. Watch
`agent.waiting` in `entorhinal.changes` and re-read for the current answer. The
marker advances when a row is added, removed, or changes reason or refusal
detail; it includes no Fonso or module data. Every such change also wakes
`agent.where_watch`.

### 13.1 When a move leaves data waiting

Every computer reads every hub move record, and older builds refuse members
they don't know. A computer whose build reads the members below lists
`agent.move.waiting` in its node record's `shared_ops`. A source writes
`waiting` or a `carried` participant only while every current fleet member
lists it; otherwise a missing module stops the move as before
(`participant_unavailable_on_target`), and a Fonso with data waiting here
cannot move (`agent_data_waiting`, `detail: {modules}`).

- **Admission.** Data still waiting here travels as carried streams: the
  module takes no part in `prepare`, `export`, `busy` or `release`, and the
  plan names it with `carried: true`. The confirmation names each module the
  destination doesn't run whose data can wait: "*Fonso* can't use *module*
  on *computer* until it's installed there".
- **Before the seal.** Each participant whose data travels (it exported
  items, or it is carried) and that the destination's node record doesn't
  list goes into the plan's sorted `waiting` list. Agent Coordination
  (`prefrontal`), Model Runner (`broca`), Third-Party Harnesses
  (`thalamus-harness`), Magic Context (`magic-context`) and Entorhinal never
  wait: a destination without one still stops the move.
  A waiting module the person wasn't told about stops it with
  `waiting_changed` (`detail: {module, waiting}`). The seal includes each
  carried module's waiting streams as they were received.
- **Receiver.** It never calls a module in `waiting`, nor a carried module
  that doesn't run here or doesn't list `carried_import` in its `describe`
  `features`; those stay waiting. A carried module that can import gets
  `carried: {kind: "move", agent_id, streams}` on `diverged`, `import` and
  `activate`, with each stream's `{sessionRef, floor, end, digest}` from
  `cut.read` (a missing `floor` reads as 0). The activation commit writes one
  waiting row per waiting module, with the module's refs and the same
  descriptors, except that each `floor` comes from a `cut.read` made after
  `cut.accept`: before that, a stream still importing reports the manifest's
  floor, which can lie below where this computer's copy starts (it already
  held a higher floor on a move back). A restart before the activation commit
  reads the floors again.
- **Source.** After `activated` it releases every participant except carried
  ones, then forgets its own waiting rows for the carried modules before
  recording `released`. An aborted move keeps them.

### 13.2 Late import

The move driver looks at the waiting rows without polling: at start, when the
daemon's catalog changes, after a move or restore writes waiting rows, and after journal
commits (a retire arrives that way). A row is considered again only once its
module's daemon entries (supervisor and catalog, including its build version)
changed since its last settled attempt; only a transient failure (an
unreachable module or daemon, a lost reply, a retryable refusal, an open move)
is retried on a timer, with backoff. When a waiting module is enabled and
ready in the daemon's lists, the driver asks `describe`:

- Without `carried_import` in `features`, the row reads `format_unreadable`
  and nothing is sent.
- Otherwise the driver takes the Fonso's move slot (the row's `importing`
  mark), then sends `import` and `activate` with the row's refs, its cut id
  and `carried: {kind: "late", ...}`. Success deletes the row. A refusal
  `incompatible_version` reads `format_unreadable`; a retryable refusal or a
  lost reply frees the slot and retries with backoff; any other refusal reads
  `import_failed` with the refusal, as does `cut_not_ready` or
  `cut_import_pending` on `import` after 15 minutes (§5). That wait is kept in
  memory, so a module restart starts it again. A settled row is tried again only once
  the module's daemon entries change, or after a restart.
- The slot is taken only while the Fonso has no open move, archive or
  restore here and is not retired or merged. While it is held, `agent.move`
  and `agent.archive` refuse `move_in_progress` with
  `detail: {late_import: module}`. The mark survives a
  restart, which resumes the same import; the participant answers a repeated
  `import` or `activate` with its saved outcome.
- A module that stops running puts its row back to `not_installed`.

### 13.3 Archive and retire

`agent.archive` takes carried streams from the waiting rows without calling
their modules to prepare or export. As for a move, the admission transaction
checks that the rows still match the plan; a changed set of module and cut IDs
refuses `waiting_changed`. The sealed restore plan marks each carried
participant with `carried: true`. The source forgets its waiting rows only
after committing the archive, when the Fonso has left this computer. An
aborted archive keeps them.

A restore of such a file follows the move receiver's rules for carried
participants. A running module that advertises `carried_import` gets
`carried: {kind: "move", agent_id, streams}` on `diverged`, `import` and
`activate`, with no `sourceCutId`. Otherwise, the activation commit writes
a waiting row using the accepted cut's stream floors (§13.1), and the same
late import path applies. This does not change how a restore handles missing
or incompatible participants that were not carried.

Carried data can be archived or restored only while every fleet member
advertises `agent.move.waiting`. In a mixed fleet, `agent.archive` refuses
`agent_data_waiting` (`detail: {modules}`, sorted) before freezing anything,
and `agent.archive_targets` adds `archive_refused: {code, modules}` for a
live Fonso with waiting rows. It also clears `can_take` for each restore target
of a carried archive. The restorer can read the authoritative plan only after
opening the file, so a mixed-fleet restore fails with `agent_data_waiting`
before calling any participant or changing residence. It aborts its restore
cut, leaving the file available to retry. A restorer too old to read the
`carried` member of a sealed participant refuses `archive_plan_unreadable`.

Once the Fonso is retired, the driver asks Backup and Restore to
`cut.discard_waiting {module, sessionRef}` each waiting stream and deletes
the row with its last stream. A success or `not_waiting` ends that stream
(`not_waiting`: the module owns it now, or no move delivered it).
`trim_cut_reserved`, `lease_acquiring`, `unavailable` and lost replies retry
with backoff. `caller_forbidden`, `invalid_request` and
`stream_label_too_long` are logged once and held until the module restarts.

See [served examples](../test-vectors/agent-waiting-v2/README.md) and
[waiting moves](../test-vectors/agent-move-waiting-v1/README.md).
