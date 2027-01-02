# `mail-assignments-v1` Served Recordings

Byte-exact served request and reply recordings from `ProjectsHandler::handle_served_request` for `mail-assignments/v1`.

Caller admission rules reflected by these recordings:

- Desktop operator routes (`mail.prepare`, `mail.commit`, `mail.result`, `mail.assignments_read`, `mail.assignments_watch`): require unscoped local `Principal::Direct` with the daemon-verified `operator_app` stamp `alfonso-desktop`. Plain `Direct`, other apps, scoped routes, and modules are refused with `caller_forbidden`. [Paired phone recordings](../mail-assignments-phone-v1/) cover the corresponding proven phone routes.
- Provider routes (`mail.restrictions`, `mail.access`, `mail.restriction_ack`): require unscoped local `reserved:<module_id>` declaring `mail-source/v1`.
- Active-owner feed (`mail.active`): requires unscoped local `reserved:basal` or `reserved:prefrontal`.

## Recordings

### Operator (`direct` + `operator_app: "alfonso-desktop"`)
- `prepare-assign.json`: first mailbox assignment (`needs_presence: true`, `rule_change: "none"`).
- `prepare-move.json`: move a mailbox between Fonsos (`previous` populated, `needs_presence: true`).
- `prepare-narrow-edit.json`: narrow an active rule (`rule_change: "narrower"`, `needs_presence: false`).
- `prepare-wide-edit.json`: widen a rule (`rule_change: "wider"`, `needs_presence: true`).
- `prepare-unassign.json`: remove an assignment (`needs_presence: false`).
- `prepare-address-taken.json`: `address_taken` refusal with `detail.owner_agent_id` and `detail.assignment_id`.
- `prepare-too-old.json`: `too_old` refusal with `detail.module_id: "cerebellum"` when `cerebellum` lacks `mail-source/v1`.
- `prepare-apple-mail-plexus-too-old.json`: `too_old` refusal with `detail.module_id: "plexus"` when assigning an Apple Mail address while installed `plexus` does not declare `mail-source/v1`.
- `commit-pending.json`: first commit recorded as `pending` until every live provider acknowledges the restriction.
- `commit-active.json`: commit immediately `active` (`effective_ms` set) once the Fonso's restriction is already confirmed.
- `commit-move.json`, `commit-edit.json`: another Fonso takes the address, and a narrower rule.
- `commit-unassign.json`, `result-unassign-done.json`: a finished removal. `revision` is the one that was removed, and `state` is `removed`.
- `result-done.json`: `mail.result` returning `{status: "done", ...}` for an applied request.
- `result-not-done.json`: `mail.result` returning `{status: "not_done", code: "changed_since_review"}` after a mid-commit mismatch.
- `result-unknown.json`: `mail.result` returning `{status: "unknown"}` for an unseen `request_id`.
- `assignments-read.json`: `mail.assignments_read` returning current assignments and restriction progress.
- `assignments-read-all.json`: the same read without `agent_id`: every Fonso's rows on all computers of the group. `agent_id` and `limit` are absent, because they belong to one Fonso. Each row also has `normalized_address`, the address in small letters.
- `assignments-watch.json`, `assignments-watch-all.json`: the notices of a watch for one Fonso and of one watch for all of them. The latter carries no `agent_id`, and its notices come in the envelope of a reply, `{"result": …}`, because Alfonso 0.6.0 reads only those. The first notice comes when the watch opens. Read again at each one.
- `assignments-read-plexus-too-old.json`: `mail.assignments_read` showing an Apple Mail assignment held `pending` while installed `plexus` lacks `mail-source/v1` (`limit.waiting: [{reason: "too_old", module_id: "plexus"}]`).

### Providers (`reserved:plexus`, `reserved:cerebellum`)
- `restriction-ack.json`: `mail.restriction_ack` from `reserved:plexus`.
- `restriction-ack-cerebellum.json`: `mail.restriction_ack` from `reserved:cerebellum`.
- `restrictions.json`: full `mail.restrictions` snapshot (`log_position`, `sync_state`).
- `restrictions-page-1.json`: paginated `mail.restrictions` page 1 (`limit: 1`, `next_cursor`).
- `restrictions-page-2.json`: paginated `mail.restrictions` page 2 (final page, `next_cursor` omitted).
- `access.json`: `mail.access {fresh: true}` with `residence: "here"`, `residence_revision`, `effective_ms: 1700`, and non-empty prior `history` interval `[700, 1700)`.
- `access-elsewhere.json`: `mail.access {fresh: true}` after the Fonso is no longer held here (`residence: "elsewhere"`, `residence_revision: "1"`), preserving `broad_access_restricted: true` and `assignments` unchanged.
- `access-unrestricted.json`: `mail.access {fresh: true}` for a live local Fonso never listed in `mail.restrictions` (`broad_access_restricted: false`, `restriction_revision: "0"`, `residence: "here"`, `assignments: []`).

### Active-owner feed (`reserved:basal`)
- `active.json`: full `mail.active` snapshot (`log_position`, `residence_revision`, `sync_state`, 2 active assignments).
- `active-page-1.json`: paginated `mail.active` page 1 (`limit: 1`, `residence_revision`, structured `next_cursor`).
- `active-page-2.json`: paginated `mail.active` page 2 (final page, `residence_revision`, `next_cursor` omitted).

### Refused callers (`caller_forbidden`)
- `prepare-refused-direct.json`: `mail.prepare` refused for plain `Direct` without `operator_app`.
- `commit-refused-direct.json`: `mail.commit` refused for plain `Direct` without `operator_app`.
- `result-refused-direct.json`: `mail.result` refused for plain `Direct` without `operator_app`.
- `assignments-read-refused-direct.json`: `mail.assignments_read` refused for plain `Direct` without `operator_app`.
- `assignments-watch-refused-direct.json`: `mail.assignments_watch` refused over `serve_watch` for plain `Direct` without `operator_app`.
- `restrictions-refused-direct.json`: `mail.restrictions` refused for plain `Direct`.
- `access-refused-direct.json`: `mail.access` refused for plain `Direct`.
- `restriction-ack-refused-direct.json`: `mail.restriction_ack` refused for plain `Direct`.
- `active-refused-direct.json`: `mail.active` refused for plain `Direct`.
- `active-refused-scoped.json`: `mail.active` refused for flow-scoped `reserved:basal`.

### Restoring wider access (11 additional recordings)

- `prepare-lift-limit.json`: the restricted Fonso has no assignments and confirmation requires presence.
- `prepare-lift-limit-assignments-present.json`: a pending assignment blocks the lift and its address appears in `detail.addresses`.
- `prepare-lift-limit-not-restricted.json`: a Fonso whose limit was already lifted cannot lift it again.
- `commit-lift-limit.json`: a verified commit sets `limit.restricted: false` at revision `"2"` while confirmation is outstanding.
- `result-lift-limit-done.json`: `mail.result` recovers the exact committed outcome with `status: "done"`.
- `commit-lift-limit-stale-after-assign-unassign.json`: an assignment made and removed after review still invalidates the lift.
- `restrictions-after-lift.json`: the restriction snapshot retains the explicit false row at revision `"2"`.
- `access-after-lift.json`: fresh provider access agrees with the snapshot and returns no assignments.
- `assignments-read-after-lift-waiting.json`: the operator read shows the lift at revision `"2"` and reports which computers are still waiting.
- `commit-assign-after-lift.json`: a new assignment is pending while providers confirm the new restriction at revision `"3"`.
- `restrictions-re-restricted.json`: the restriction snapshot reports explicit true at revision `"3"`.

### Offline, pending and unverified (5 additional recordings)

- `restrictions-shared.json`: a computer in a group names it in `fleet_id`. The member is absent while there is no group.
- `restrictions-offline.json`: the same rows after the hub's subscription was lost, with `sync_state: "offline"`. It stays `offline` until everything the hub held at the new connection is applied.
- `access-pending-apple-mail.json`: a pending assignment has no `effective_ms` and an empty `history`.
- `commit-not-verified-declined.json`: the person declined; `detail.cause` is `operator_declined`.
- `commit-not-verified-just-cancelled.json`: nobody was asked, because the last check was cancelled moments ago; `detail` has the same `cause` with `reason: "backoff"`, and `retry_after_ms` if it's known.
- `commit-not-verified-not-shown.json`: no answer came from the person; `detail.cause` is `operator_presence_unavailable`, with `reason` when one is known. A closed route answers `route_closed`.

### Ending all assigned addresses (10 additional recordings)

- `prepare-end-all.json` and `prepare-end-all-and-lift.json`: the review lists both addresses, including the pending one, and shows the resulting `limit`. Only lifting needs presence.
- `commit-end-all.json` and `commit-end-all-and-lift.json`: one commit ends both addresses. Each item reports the revision that ended and `state: "removed"`.
- `commit-end-all-stale.json` and `commit-end-all-and-lift-stale.json`: adding another address after review invalidates it; nothing is removed.
- `prepare-end-all-too-old.json` and `prepare-end-all-and-lift-too-old.json`: a member that can follow single-address changes but not `mail.end_all` is named in `detail.computer_name`.
- `phone-end-all.json` and `phone-end-all-and-lift.json`: the reduction has no phone question; lifting shows the English question and the matching phrase values for the same addresses.

## Regenerating

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo nextest run --workspace --locked --bin ck-entorhinal -E 'test(=mail_assignments::tests::served_vectors)'
```

Check `SHA256SUMS` from this directory with `sha256sum -c SHA256SUMS`.

`mail.assignments_read` answers `sync_state` `current` or `offline` only. The reads of the mail providers
also have `stale`: connected, but some entries of the shared list are still to be applied. After a refused
`mail.assignments_read`, an open `mail.assignments_watch` sends its notice again five seconds later.
