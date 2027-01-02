# Hub move v1

These samples come from the Entorhinal management handler. With
`hub-move-callosum/v1`, Direct and unscoped local `reserved:callosum` can admit
one hold at a time. A live same-key replay returns the original deadline. An
unused key receives `hub_move_held` while another hold is live, and an ended
key receives `request_key_reused` even when no hold is live. Keyed cancellation
clears only the matching live hold. Callosum must supply the key; Direct can
still clear a timed hold with `{}`. Paired computers may only read `hub.move_status`.

`target-admission.json` covers `hub-admit-target/v1`. An omitted target keeps
legacy behavior; `null` or a machine outside the verified active membership
is cross-fleet. A cross-fleet refusal names each locally archived Fonso in
`detail.agents`. A cross-fleet move or any move that supersedes a committed hold
returns `persistent: true` instead of a deadline. An active hold fences archive
admission as well as moves.

`member-admission.json` covers opt-in `hub-admit-member/v1`: moving to a specific
computer with `target_must_be_member: true` refuses a paired but unjoined target,
then admits it once its membership has been applied. This option is not for
cross-fleet joins. `target-admission.json` keeps its legacy bytes.

Callosum can abort an uncommitted hold by key, including before admission
arrives. Only Callosum can commit persistent holds. A committed switch with an
unknown target remains held until Callosum refines the same key to the target
hub ID. A different target or a return to `null` is refused after refinement.
An offline committed hold stays in force if a superseding move aborts, and is
replaced only when the new move commits. An exact installed target may clear
the committed hold immediately; an unrelated hub does not clear it.

Status samples cover expiry, seeding, a fence, a pending join, and an unrecorded
hub. All times are milliseconds since the Unix epoch. A monotonic timer measures
the remaining hold once the process is running, so a wall-clock change does not
extend an active hold.

Claim generations are compared from the signed records. Role leases are not copied.
The first valid role preference to land wins: the signed preference has no ordering
field. A conflicting preference means one computer's old cache lagged; the operator
can set the preference again on the new hub.

`hub.move_status` states:

- `installed`: the store's hub is running and no hold, fence, or join is active.
- `seeding`: the connection has moved to a new hub whose records are still being copied.
- `fenced`: writes are blocked after a bucket reset or while the log tail is stalled.
- `backfill_incomplete`: the applied hub log or committed epoch is not yet retained.
- `join_pending`: a different fleet was noticed on the new hub and the join has not finished.

When `state` is `fenced` and the cause is known, `cause` names it: `lists_parted`
(the lists went apart after a common start), `bucket_reset` (the hub's list was
emptied or made anew while not seeding), `log_gap` (entries between the local
position and the hub's are missing), `signature_invalid` (a signature or member
episode could not be verified), or `record_unreadable` (an entry could not be
decoded or applied). `cause` is omitted when the cause is unclear or unknown, is
never `null`, and is omitted on every other state. The fourth `hub.move_status`
sample (index 3) is `fenced` without `cause`; the last five samples cover
`lists_parted`, `bucket_reset`, `log_gap`, `signature_invalid`, and
`record_unreadable` in that order.

`installed_hub_id` is null when no hub has been recorded yet; the reply then still
reports `installed` with `moves_held` false. `join_pending` covers the whole join
from the moment the different fleet is noticed until the apply finishes.

Regenerate `admit-move.json` and `cancel-move.json` with
`ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- hub_move_served_vectors_and_monotonic_hold`.
Regenerate `target-admission.json` with
`ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- hub_move_target_and_commit_served_vectors`.
Regenerate `member-admission.json` with
`ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- hub_move_member_admission_served_vectors`.
`move-status.json` retains its published bytes. Verify all recordings with
`sha256sum -c SHA256SUMS` from this directory.

`own-start.json` covers `hub-own-lists/v1`: validate the self target, admit and
repeat a persistent request, commit it before the new pin is known, refine it
without releasing the hold, and cancel it before starting the new group.
Regenerate with `ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- hub_own_start_move_served_vectors`.
`own-start-health.json` records how setup, an update, and a refusal show up in
module health. Regenerate it with the `hub_own_start_health_served_vectors` filter.
