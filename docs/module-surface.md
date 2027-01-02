# Module surface

A Fonso is your long-lived AI partner.

Every operation entorhinal serves through the subc daemon, grouped by topic,
with the rule that decides who may call it. The manifest
(`manifest()` in `crates/entorhinal-module/src/main.rs`) declares each one as
a query or a mutation; `ck-entorhinal --manifest` prints it.

## Doctor

Fonsos and Projects advertises `doctor/v1`. `ck doctor` can run these verbs
without connecting to the daemon or taking the store lease:

- `ck-entorhinal doctor manifest` prints the generated diagnostics manifest,
  including the log sources and templates, and does not open the store.
- `ck-entorhinal doctor check --json` checks the store version, local project
  folders and their approvals, and packages in the install set waiting for
  approval on this computer. An unreadable folder is not reported as missing.
  The quick check finishes within 10 seconds.
- `ck-entorhinal doctor check --json --full` also checks SQLite integrity and
  runs the same registry-to-journal comparison as `ck projects verify`, on a
  copy in memory. `registry.journal_mismatch` is an error only when the replay
  differs from the stored records. `registry.root_key_outdated` is a separate
  warning with the project name and local folder in its evidence.
- `ck-entorhinal doctor fix <id> --digest <digest> [--full]` refuses: this
  module does not apply automatic fixes. When there is a manual command, it
  appears in the finding's local `command` evidence; public reports replace
  it with a short identifier rather than including the command text.
  A command too long for the wire format is omitted rather than shortened.

The checks read `$XDG_DATA_HOME/cortexkit/entorhinal/store.db` without
migrating it or creating files. If SQLite sidecars exist, the check reports
`store.in_use` instead of opening SQLite. The version check reads the SQLite
header and the registry's migration ledger. It does not query projections or
replay the journal on an older or newer schema. The daemon supplies the authoritative
computer ID during registration, so the offline check cannot tell whether
the store belongs to another computer; `ck health entorhinal` reports this
while the module runs.

Until adoption, changes to a copied store refuse `store_from_another_machine`:
"This database comes from another computer. You can read it here, but nothing
can be changed yet." `store.adopt {same_machine?}` requires an unscoped Direct
operator and confirmation. Unless `same_machine` is true, a previously shared
store requires a live read of the same first entry in its shared list before
and after confirmation. If the read can't prove this, the operation refuses
`shared_list_not_reached` with a `wait` cause in `detail.causes` and leaves the
database unchanged.

## Placement facts

- `placement.read {after?, limit?}` is open to every principal and uses the read
  connection. It returns `{"result":{"facts":[…],"next":…|null,"through":N}}`.
  `limit` defaults to 256 and must be 1–1024; unknown parameters and invalid
  limits or cursors refuse `invalid_request`. The opaque cursor carries the
  serving process's incarnation (its random per-start identifier); a cursor
  naming another incarnation restarts at position 0. `through`
  is the highest position served (or the starting position for an empty page).
- Each fact has fields in order: `fact_id`, `supersedes`, `project_id`,
  `workspace_id`, `effective_from_ms`, `recorded_at_ms`. The nullable fields
  `supersedes` and `workspace_id` are always present. Effective time is clamped
  non-decreasing per project; recorded time
  retains the writer clock. `supersedes` is currently always null.
- `placement.backfill {requestKey?}` is a one-time shared write for Direct clients
  (local processes such as `ck`), after Verify it's you
  (`ck projects placement-backfill`). It replays
  this machine's journal and ships exact rows, including deterministic ids.
  It refuses `sharing_not_enabled`, `placement_already_backfilled`,
  `placement_facts_exist`, or `placement_history_time_unknown` (with the seq).
  An empty history still activates future facts. After activation, every change
  to project existence or effective workspace journals its facts atomically,
  including registration, upgrades, seed import, compound writes and removal;
  same-workspace assignment produces none. Snapshots carry facts and activation
  to joined machines. Backfill ids are `b:<author>:<seq>:<project_id>`; later ids
  are `e:<entry_id>:<project_id>`. Request-key retries add nothing.
- The existing bus publisher also sends each unpublished fact, in insertion
  order, to `ck.{acct}.event.entorhinal.placement_fact.v1`. The body is exactly
  the serialized fact object above, including null fields and without a result
  wrapper, and must be under 4 KiB. `Nats-Msg-Id` is the `fact_id`. Local
  checkpoints are written only after the EVENT server acknowledges delivery;
  remote-applied facts are published too. Failures retry with the change
  publisher's backoff, independently of KV marker updates.

## Capabilities

entorhinal provides `project-identity/v1`, `agent-identity/v1`, `agent-current-sessions/v1`,
`permissions/v1`, `grant-revoke/v1`, `themes/v1` and `tool-provider/v1` (with the call-modes capability of the
tool-provider role). It requires none. Shared registry state lives on the hub;
reads use the local store and watches. Fonso moves use engram's session door
to carry data, not to coordinate the move.

## Settings

Entorhinal takes `/agent_requests` from the daemon's effective settings for
this computer. Changes take effect for new requests without a restart; a
missing value uses `ask_allow_always` (the Balanced default), while an
unreadable value fails closed to `ask_with_check`.

| Value (tightest first) | Fonso tool requests |
|---|---|
| `ask_with_check` (Locked) | Ask with the computer's check; do not offer or use standing grants. |
| `ask_allow_always` (Careful, Balanced, default) | Ask unless covered; offer "Always allow" for eligible requests and use existing grants. |
| `no_question` (Open) | Allow without a card and audit the decision, unless a package needs the person's choices, consumer approval or publisher trust. |

The setting is `lower_only`: an earlier value in the table is tighter. It
does not change caller admission, folder approval, or separate operator
actions. See the [consent contract](consent-contract.md#1-tools) for details.

## Health

`ck health entorhinal` reports cached health gauges and request latency without
waiting for the store slot. The `latency` object has fixed `resolve`,
`resolve_project_id`, `enumerate`, `agent.resolve` and `other` buckets; each
contains `count`, `totalUs`, `maxUs`, `over500ms` and `over3s`. `storeUnavailable`
counts requests refused before storage was ready, and `readyAfterMs` records
the first successful store-open time from process start. Requests slower than
500 ms also emit one fleet warning; a `resolve` warning includes its
  `canonical_root`.

The following fields no longer change:

| Value | Metric keys |
|---|---|
| `0` | `logOwnEntriesAppliedFromLog`, `claimRefreshed`, `claimConflicts`, `claimFailed`, `claimVersionUnknown`, `claimSubjectMismatch`, `claimMalformed`, `selfAuthorConflicts`, `moveInboxRejected` |
| `false` | `roleRefreshFailed` |
| `null` | `claimError` |

Moves add three counters, each counting since the module started:
`sessionBindingsCarried` (session bindings this machine wrote into the
session-bindings stream of a move out), `sessionBindingsInstalled` (carried
bindings this machine installed as they were on the source) and
`sessionBindingsPlaceholders` (carried bindings it installed as placeholders
because another binding here already held their host or runner session).
See [agent-move-contract.md](agent-move-contract.md) section 11.

The bus publisher adds `busChangesPuts` (successful KV puts),
`busChangesFailures` (failed publishing attempts) and `busChangesConnected`
(whether the last publishing pass succeeded for both the KV change markers
described below and placement facts).
`placementFactsPublished` counts current facts with a local acknowledged
checkpoint; `placementFactsUnpublished` counts current facts still awaiting one.
Checkpoints whose facts no longer exist do not count. All are cached atomics;
a bus outage never delays health or registry reads.

After 60 seconds since the first failed explicit connection to the local
account bus, with no successful connection since, health reports `Degraded`
with detail `bus_unreachable` unless a store detail takes precedence. The
`busUnreachableSinceMs` metric gives the first failure's Unix timestamp in
milliseconds, even during the 60-second grace period. Any successful local
connection clears the streak and omits the metric. Deliberate closes do not
start a streak, and failures inside the bus SDK's automatic reconnect loop
are not visible to the module. The federated hub is still reported separately,
including `hubConnected` and `hubResetBucket`.

When sharing is enabled and the bus reports that no hub is chosen for at least
60 seconds, live health reports `Degraded` with detail `hub_not_chosen`: “No main
computer is chosen for your shared list, so shared changes can't be saved.” A
chosen hub that cannot be reached is not reported as unchosen; the existing
catch-up warning uses `hub_not_ready`.
Pending joins and hub moves keep their own health summaries. The offline doctor
checks do not query the bus; use `ck health entorhinal` for live hub state.

When SQLite reports that `store.db` is corrupt or is not a database, the module
continues to serve requests and health is `Failing` with detail `store_damaged`
and cause `database_damaged`. Health and the full doctor check say “Fonsos and
Projects' store failed its integrity check. Leave the folder as it is and send a
report with `ck doctor --issue`.” Store-dependent requests refuse immediately
with the same message and a non-retryable `store_damaged` error, except
`restore.here`, which returns `{"here_now":[{"what":"unreadable"}]}` inside the
normal result wrapper. This applies both at startup and when SQLite detects
damage while serving. The module does not repair or move the file. A held lease,
busy or full disk, permission problems, and a newer schema are not damage.

While the hub log waits at an entry it can't verify yet, `hubLogHold` is
`{code, writer}`: `writer_unknown` when this computer has no key for the writer,
or `vouch_conflict` when the computers vouching for it disagree, with their ids
in `vouchers`. Pairing this computer directly with `writer` ends either hold.
`hubVouchBlockedBy` names the computers that keep this one from
[vouching for its peers](hub-log-contract.md#vouching-for-another-computers-key),
usually because they need an upgrade. Both are omitted when they don't apply.

## Bus change markers

Entorhinal writes the account-local `entorhinal.changes` KV bucket, whose
physical name comes from `AccountNames::module_bucket_name("entorhinal", "changes")`.
ck-bus provisions it with history 1, no TTL and a 512-byte value cap;
prefrontal, Plexus and Magic Context have read access. The values are
revision hints only, never names, paths or rows. Watch a key, then re-read the
owning operation for data.

| Key | Value | Owning operation |
|---|---|---|
| `registry` | `{"generation":N,"incarnation":"…"}` | `enumerate`: journal head and process incarnation. Also re-published on a change to `hub.join_status`, even if the journal did not advance. |
| `agents` | `{"generation":N,"incarnation":"…"}` | `agent.changes`: newest identity-change journal sequence, excluding project-only writes. |
| `agent.waiting` | `{"generation":N,"incarnation":"…"}` | `agent.waiting_for` and `agent.where_many`: the machine-local waiting revision, advanced when a waiting row is added, removed or changes reason or refusal detail. |
| `computer.rest` | `{"token":"…"}` | Reread `computer.rest_status` when this opaque marker changes. |
| `profile` | `{"token":"…"}` | Unscoped `user.get`: exactly its content-derived change token. |
| `hub.reconcile` | `{"token":"…"}` (32 lower-case hex digits) | `hub.reconcile_status`: re-read when the incident, apply state, error code or permission recovery completion changes. Replay progress alone does not change the token. |
| `catalog.status` | `{"generation":N}` | `catalog.status_watch`: the process-local pinned-version status generation. |
| `catalog.install` | `{"generation":N,"incarnation":"…"}` | `catalog.install_generation`: the machine-local install generation revision. Re-read after the marker changes. |
| `fleet_epoch` | `{"generation":N,"incarnation":"…"}` | `fleet.epoch_current`: advances when the verified committed hub epoch or highest committed epoch held here changes. |

One background task publishes all keys on startup.
It wakes on journal commits, reconciliation state changes, waiting row changes, catalog status and install-generation
changes, and fleet epoch cache changes, and publishes only values that differ from its last
successful puts. When the bus connection changes, it republishes every key.
Role updates do not wake it. It uses a separate SubcConsumer client connection
and BusClient credentials, not the module's registered connection. This local
account connection keeps publishing even when shared hub writes are fenced.
A missing bucket or unavailable bus is retryable with
1-second exponential backoff capped at 60 seconds: one warning starts the
outage and one recovery message reports the failed-attempt count. Nothing is
published without an open store. Stores from another machine do not publish.

## Admission, in general

The daemon stamps each route with a principal when it opens. entorhinal
applies these checks, in order, before decoding a request
(`ProjectsHandler::admit_with` and `authorize_write` in `main.rs`):

1. Operation-specific rules for the permission and user-profile operations.
2. **Flow scope.** Any mutation on a route opened under a flow's scope refuses
   `flow_scope_not_admitted`, whoever opened it.
3. **Write rule.** By group, as the tables below say. A route with no recorded
   principal never passes a write rule.

Except for the permission and user-profile queries, `catalog.available`,
`catalog.preview_release`, and `catalog.publishable_scopes`, queries are open
to every caller, including flow-scoped and unverified routes.

When a mutation needs Verify it's you, the daemon normally asks the operator to
verify it's you and names the exact change. The folder operations below skip
Verify it's you on a trusted Alfonso Desktop route;
`ck` still asks. One Verify it's you is outstanding at a time (a second request
refuses `operator_confirmation_busy`); it is withdrawn when the caller's route
closes or entorhinal's 270-second deadline expires. Entorhinal reports those
cases and an explicit decline as `operator_declined`. If the daemon can't get an
answer or show Verify it's you, it refuses `operator_presence_unavailable`.
The daemon chooses how Verify it's you asks, for example Touch ID or the
account password on macOS, Windows Hello on Windows, and a polkit password
dialog on Linux once `ck setup` has installed its polkit action. Without that
action, or without a running polkit agent to show the dialog, the mutation refuses that way.

Principals in the tables:

| Name | Meaning |
|---|---|
| Direct | A local client such as `ck`. Every local process, including a Fonso's shell, connects as Direct. |
| executive | `reserved:prefrontal`, the module that attaches worker containers and relays the operator's Fonso changes. |
| orchestrator, host | The daemon's sole provider of `agent-orchestrator/v1` or `agent-host/v1`, resolved per route. |
| any | Every caller. |

Tests: `writes_are_refused_unless_the_operator_or_the_executive_opened_the_route`,
`self_admitted_methods_pass_the_write_gate_for_every_principal`,
`queries_are_answered_for_every_principal`,
`a_flow_scoped_route_cannot_write_even_with_the_executives_principal`,
`the_handler_refuses_a_write_on_a_bound_flow_route`,
`every_declared_mutation_is_write_checked`,
`route_closure_wins_ready_prompt_and_lock_and_admission_slot_gap`.

## Catalog releases

| Operation | Mode | Admission and result |
|---|---|---|
| `catalog.publishable_scopes {}` | Query | Unscoped Direct or an unclaimed paired Alfonso Desktop or phone; declared for Connected Devices `app` and `phone` grants. Checks the receiving computer's vault keys against its mapped registries. Returns `state: "ok"` with `scopes` and `other`, or `state: "unavailable"` with a `reason` and no lists. |
| `catalog.preview_release {release_dir, scope, expect?}` | Query | Unscoped Direct or an unclaimed paired Alfonso Desktop or phone; declared for Connected Devices `app` and `phone` grants. Checks the immediate package directories on the receiving computer and returns the package list and its `release_digest`. Optional `expect` checks a single package against the reviewed files. |
| `catalog.publish_release {request_key, release_dir, registry, scope, release_digest}` | Mutation | Same admission and Connected Devices grants as preview. Requires a matching digest and presence on the asking device before signing; trusted local Desktop also prompts. Returns an outcome for each package. |

A paired route must be `reserved:callosum` with a daemon-stamped federated `app`
or `phone` scope and no Fonso or flow claim. The publish prompt always includes
the scope, package count, full release digest and any asking-device label. It
shortens the package list to fit and refuses with `operator_summary_too_long`
only if the heading, digest and label alone exceed the operator summary limit.
Single-package `catalog.publish` remains Direct only.

## Themes

All `theme.*` operations require an unscoped Direct route on this computer.
Alfonso checks the live manifest for `themes/v1` before sending any of them.
They are not available to flows or paired apps. Installing and removing only
change local looks and neither executes theme code nor grants access, so neither
asks for Verify it's you. Publishing still uses the Catalog release operations.

| Operation | Mode | Result |
|---|---|---|
| `theme.available {query?, cursor?, limit?}` | Query | One page, `{themes, cursor?, skipped?}`. Each valid row has `{name, version, title, summary, publisher: {scope, first_party}, forked_from?, pattern?, modes, previews, installed?}`. Previews are keyed by mode with `{sha256, bytes}`; `installed` is `{version}` for a locally usable theme. `skipped` counts unreadable rows in this page. |
| `theme.preview {sha256}` | Query | `{sha256, bytes, data}` for a preview still served by the registry. Accepts any 64-hex digest, verifies it and the preview's PNG header, and returns at most 614,400 bytes as standard base64 in `data`. |
| `theme.install {name, version?}` | Mutation | An installed row, described below. Defaults to the highest listed version. With an exact version, `listed` is `null` if the look could not be checked. The same locally installed exact version is returned without a network request. |
| `theme.read {name, path, offset?, sha256?}` | Query | `{sha256, offset, bytes, total, data}`. `offset` defaults to 0; `bytes` counts the returned raw bytes, at most 1,048,576, and `data` carries those bytes as standard base64. Pass the first response's hash to subsequent calls so a replacement returns `theme_changed` instead of mixing file versions. |
| `theme.installed {}` | Query | `{themes}` from this computer's store; does not contact the registry. |
| `theme.remove {name}` | Mutation | `{removed}` is true if the local row was removed, false if it was absent. |
| `theme.published {}` | Query | `{themes: [{name, versions: [{version, look, reason}]}]}`. The look is `waiting`, `listed` or `refused`; `reason` is a service code or `null`. Only currently publishable scopes and names known to this computer's signed publish cache are queried. Themes published on another computer appear on that computer, not here. |

An installed row has `{name, version, archive_sha256, title, summary, publisher,
forked_from?, pattern?, modes, listed, files: [{path, bytes, sha256}], state, update?}`.
`forked_from`, if valid, names the original package as `{name, version}`.
`pattern` is `wasm` or `js`. An installed row derives it from the verified
files. If `pattern` is absent from an available row, the service didn't say.
`state` is `ok`, `withdrawn`, or `removed`; a removed row is kept until
`theme.remove` but cannot be read. `update: {version}` is present when the last
successful hourly check found a higher listed version. Watch the `themes` key
in `entorhinal.changes` to know when to read the inventory again.

## Withdrawing a published version

| Operation | Mode | Admission and result |
|---|---|---|
| `catalog.withdraw {package, version, reason, registry?}` | Mutation | Direct only; not declared for Connected Devices. Asks for Verify it's you, then signs and sends the request to the registry. |
| `catalog.unwithdraw {package, version, reason?, registry?}` | Mutation | Same admission. Makes a withdrawn version available again. `reason` may be omitted or `null`. |

`package` is the canonical `@scope/name` and `version` an exact version of at
most 64 bytes. `reason` is one line of plain text, at most 500 characters,
without control or text-direction characters. `registry` may be omitted only
when exactly one registry is configured. A bad field returns `invalid_params`
with `detail: {field}`.

Before asking for Verify it's you, the module reads the version from the
registry and authenticates its signed status. It returns `not_found` for an
unknown package or version, and `action_not_allowed` unless a withdraw starts
from `available` or an unwithdraw from `withdrawn`. The prompt names the
package, version and registry host in full and shortens only the reason.

The result is `{name, version, registry, action, state, sequence,
archive_sha256, reason, status}`, where `status` is the registry's new signed
status, already verified. `status_sequence_conflict` means another change
applied first. `status_unavailable` means nothing changed, and its message says
how long to wait. An error message that says the outcome is unknown means the
request may have applied; repeating the command checks the current status first.

`expect` is an object with a `files` array of 1–64 entries. Each entry is either
`{path, sha256}` or `{path, json}`; neither the object nor the entries accept
unknown fields. Paths must be unique, relative to the package directory, and
valid archive member paths with `/` separators. Invalid expectations or a
release with a package count other than one return `invalid_params`.

The expected paths must match the complete set of files read for the archive.
`sha256` is 64 lowercase hex digits and checks the exact file bytes. `json`
compares a JSON value to the parsed file: object key order is irrelevant, array
order matters, and the file must follow signed-catalog JSON rules (no duplicate
keys or non-integer numbers). A difference returns `operator_approval_stale`
with `detail: {path, reason}`, where `reason` is `changed` (including invalid
JSON), `missing`, or `extra`. The reply names the first difference in bytewise
path order across both file sets. A match adds `expect_matched: true` beside
`release_digest`; omitting `expect` leaves the reply unchanged.

## Projects

Most project mutations are admitted from Direct or the executive; anyone else
gets `write_not_permitted`. `register`, `project.register_many`, `add_root`, and
`set_workspace_root` are admitted from Direct and paired Alfonso Desktop. `remove_root` and
`assign_workspace` also admit paired Desktop, in addition to Direct and the
local executive. `attach_root`,
`approve_root`, `approve_root_confirmed`, `approve_project`, `approve_projects`,
`approve_workspace_root`, and `approve_workspace_root_confirmed` also admit paired
phones. For these seven methods a paired route must be `reserved:callosum`
with a daemon-stamped federated `app` or `phone` scope, without a Fonso or
flow claim. `unapprove_root`, `unapprove_project`, and
`unapprove_workspace_root` are Direct-only. None of these methods are admitted
from the executive.
`attach_derived_parent` remains admitted from the executive without Verify it's you.
A Direct `assign_workspace`, `upgrade_implicit` or `seed_import` that would
move active Fonsos' name claims into another workspace first asks for Verify
it's you. Taking a placed project out of its workspace also asks for
Verify it's you. Kind and pack changes have their own Verify it's you rules below.
[projects-and-roots.md](projects-and-roots.md) covers the concepts.

An explicit `projectId` supplied to `register` must start with `pj-`, for
example `pj-my-app`. Other prefixes are reserved for consumers. A different
prefix returns `reserved_project_id_namespace` before prompting. The
`pj-implicit<digits>-` namespace remains reserved for path-derived IDs.
Omitting `projectId` lets the registry choose the ID.

`register`, `assign_workspace`, `upgrade_implicit`, `seed_import`, and the
workspace-root writes trim supplied workspace IDs. An ID that is empty after
trimming or longer than 512 UTF-8 bytes refuses with `invalid_workspace_id`
before the write. Journal replay uses the IDs already recorded, even if a new
request would refuse them.

`register`, `project.register_many`, `attach_root`, `add_root`, `approve_root`,
`approve_project`, `approve_projects`, non-null `set_workspace_root`, and `approve_workspace_root`
use named Verify it's you for Direct calls. The daemon can skip
Verify it's you for trusted local Alfonso Desktop. With `ck`, Verify it's you
names the change. `approve_root_confirmed` and `approve_workspace_root_confirmed`
always use plain Verify it's you, which the daemon cannot skip. Paired devices
ask for Verify it's you on the asking device, which names the target computer when its
name is known. When another known computer has the same name, the label is
`‹name · prefix›`, where `prefix` is the shortest unique prefix of its machine
ID, at least eight hexadecimal characters. The target checks and records its
own approval. If the checked
registration epoch, workspace root path, or workspace root file identity changes before committing,
the request refuses `operator_approval_stale`. The checked variants carry
`expected_registration_epoch` / `expected_file_id` from the corresponding
`enumerate` fields. If the expected value differs from the current one, they
refuse `operator_approval_stale` with `detail: {expected, current}` before
prompting. They also recheck the binding after confirmation, just like the
unchecked variants.
With `workspace-expected-root/v1`, `approve_workspace_root_confirmed` also
accepts optional `expected_root` to bind the approval to the exact path shown
on the asking device, even if a moved folder retains its `fileId`. A path
mismatch uses the same stale error with the expected and current paths in
`detail` (`current` is `null` if the root was cleared). An empty or
whitespace-only `expected_root` is `invalid_params` before prompting. Omitting
the field keeps the existing file-identity check; `enumerate` is unchanged.
Registration and root additions approve bound folders in the same local
transaction. Git checkouts use their Git token; plain folders outside a Git
repository use the canonical path and filesystem identity. Neither binding
evidence nor folder approval is sent to other machines. The replies
include `folderApprovals` with `{root, state}` for each root and a `reason` for
each folder left unapproved because it could not be bound. Direct calls to
unapprove or clear a workspace root do not prompt.

Bound roots keep the same response shape, including `incarnation.kind: "token"`
and an opaque `incarnation.value`. A plain folder that becomes a Git checkout
reads `replaced`. A Git-bound root whose Git metadata disappears still reads
`unverifiable`. Neither retains its approval, and either can be explicitly
rebound to the new identity and then approved. An approval refusal for an
unverifiable folder keeps `root_not_bound` and provides `detail: {reason, root}`
(for the first unverifiable folder in a batch). Reasons include `folder_missing`,
`folder_unreadable`, `folder_path_changed`, `not_repository_root`,
`not_a_git_repository`, and `git_identity_unavailable`.
With `reason: "folder_unreadable"`, `detail.timed_out: true` means the folder read ran out of time, which can happen when macOS asks for access or a disk is slow or missing; the field is omitted otherwise.

`approve_projects` takes `{canonicalRoots, expected: [{projectId, root}], requestKey?, actor?}`
and resolves those paths to distinct projects. `expected` is the exact set of
folders shown in the client's preview as awaiting approval. If it differs from
the server's set, the batch refuses `operator_approval_stale` before prompting.
It also refuses before prompting if any root to be approved is unbound or
unverifiable, naming all such folders. It requests confirmation only if there
are roots to approve. The reply is
`{approved: [{projectId, name, roots}], alreadyApproved: [{projectId, name}], generation}`.
`roots` lists only the folders newly approved on this machine. If any checked
project or folder changes before the confirmed write commits, the entire batch refuses
`operator_approval_stale`. Retrying a batch that wrote approvals with the same
`requestKey` returns the original reply without Verify it's you again.

`project.register_many` creates new workspaces and registers projects after one
confirmation. It takes

```json
{
  "requestKey": "import-1",
  "newWorkspaces": [{"workspaceId": "wk-studio", "name": "Studio"}],
  "projects": [{"projectId": "pj-alpha", "name": "alpha", "workspaceId": "wk-studio", "roots": ["/work/alpha"]}]
}
```

`newWorkspaces` can be omitted. Each project takes the fields of `register`
except `requestKey`; unknown fields refuse. `requestKey` is required, up to 200
characters after trimming. A batch has 1 to 200 projects and at most 200 new
workspaces, each with a different `workspaceId`. A request outside these limits
refuses `invalid_params` before prompting. The prompt gives the number of
projects and workspaces and as many names and folders as fit.

After confirmation, workspaces are created first, then projects are registered,
both in request order. Each is its own journal entry, or its own shared entry
when sharing is on, so one refusal does not undo or stop the others. The reply
has one row per request entry, in the same order:

```json
{
  "workspaces": [
    {"status": "created", "workspaceId": "wk-studio", "name": "Studio"},
    {"status": "refused", "workspaceId": "wk-old", "error": {"code": "workspace_exists", "message": "wk-old"}}
  ],
  "projects": [
    {"status": "registered", "project": {"projectId": "pj-alpha", "...": "the register reply"}},
    {"status": "refused", "name": "beta", "error": {"code": "root_not_found", "message": "..."}}
  ]
}
```

`error.detail` is present only when the refusal has one. A project gets the same
refusals as with `register`. If its workspace was refused in this batch, it is
not registered and its row has `workspace_not_created` with
`detail: {workspace_id}`, even when a workspace with that ID already exists.

When every entry has an outcome, the reply is saved on this computer. The same
`requestKey` with the same request returns those bytes without a prompt; with a
different request it refuses `request_key_reused` without a prompt. Declining
refuses `operator_declined`. An unanswered or unavailable prompt refuses
`operator_presence_unavailable`. Both create nothing.

If the store or hub becomes unavailable, or the caller's route closes, the
batch stops and refuses the whole call. Entries already written stay, and no
reply is saved. Send the same request with the same `requestKey` again: it asks
for confirmation once more, keeps the entries already written and finishes the
rest.

Setting or approving a workspace root requests one confirmation, naming the
workspace and folder. A workspace root, like a plain project folder, is
approved for its filesystem identity; a replacement at the same path reads as
unapproved.
A change between validation and commit refuses `operator_approval_stale`.
When setting a root whose file identity cannot be read, the write records the
path without approving it, and the reply includes
`unapprovedReason: "file_id_unavailable"`. The three workspace
root mutations return the resulting `approval` when a root remains set.

Setting or clearing a project's memory pack requires Verify it's you. A set
resolves an exact version (the newest unblocked version if omitted) and verifies
that it is a project-role memory profile from a trusted publisher before
prompting. If the checked target changes before the write, the request refuses
`operator_approval_stale`. Setting the recorded version again or clearing an
unset pack succeeds without Verify it's you or a write. Pack records replicate between
machines but are not exposed by `journal_tail` or `agent.changes`. Missing
archives are fetched and verified on the receiving machine.
Both writes use `project_pack.set` in the shared log; a clear carries
`pack: null`. Use `ck projects pack show|clear <project-id>` or
`ck projects pack set <project-id> <name[@version]>`.

`project.set_default_pack` needs no Verify it's you and accepts only `reserved:prefrontal`
and `Direct`. It records the signed default for a project with a domain and no
pack record. A match requires the newest non-blocked version to be certified
against the CortexKit root, have project role, and list the domain in
`default_for`. It never replaces a record, even if the registry changes the
default. `no_domain`, `pack_already_set`, and `no_default_pack` explain why no
record was written. If the registry or archive cannot be reached, it keeps the
catalog network refusal (for example, `registry_transport`, `registry_timeout`,
or `status_unavailable`) instead of treating the check as `no_default_pack`.
A repeat with the same request key returns the cached reply
without writing. The shared record uses `set_by: "project.set_default_pack"`.

`ck projects pack seed` prints every project with a domain and no pack record,
including the default it would record or the reason it would skip that project.
It submits the preview's digest; if the plan changed, the module refuses
`operator_approval_stale` before prompting. One Direct Verify it's you approves
the unchanged plan. Each approved row is a separate shared write that still
refuses to replace a pack set in the meantime. A plan with no eligible projects
prints “nothing to seed” and does not prompt.

| Operation | Kind | What it does |
|---|---|---|
| `resolve` | query | Resolve a filesystem path to its registered or implicit project identity. `matchedRoot` names the registered root that contains the path. With `include_unmanaged: true`, also look for a machine-local unmanaged project before falling back to an implicit identity. A paired desktop may call it on the holder. |
| `resolve_project_id` | query | Look up a project by its durable id and return its registration record. |
| `project.ensure_unmanaged {path, mark_opened?}` | mutate | Find the owning registered or unmanaged project, or create a machine-local unmanaged identity. Returns `{project_id, path, unmanaged, created}`. Rejects filesystem roots, the home folder itself, and temporary folders. Only local `reserved:thalamus-harness` (marks opened), `reserved:magic-context` (does not mark opened), and Direct (optional boolean `mark_opened`, default `false`). |
| `project.remove_unmanaged {project_ids}` | mutate | Delete unopened unmanaged identities, not folders. Takes 1–2048 IDs and returns `{removed, kept: [{project_id, reason}]}`; keep reasons are `managed`, `opened`, and `not_found`. Only local Direct or `reserved:magic-context`. |
| `project.unmanaged_root {project_id}` | query | Read `{project_id, root, unmanaged: true}` for a local unmanaged identity, or `{project_id, unmanaged: false}` when absent. Open read under `bind-no-project/v1`. |
| `project.computers {}` | query | List current fleet computers with folders by project and workspace, without paths or approvals. `thisComputer` is the serving daemon's 32-hex machine ID (the same as `node.self.box_id`) and is omitted when unknown. Project computers include sorted `rootKeys` and `unkeyed`; a missing display name is omitted. Available to any local principal and to paired apps and phones. |
| `project.computers_watch {}` | watch | Same audience as `project.computers`. Opens with `{kind: "resync", cursor: {incarnation, seq}}`, then sends the same cursor-only notice when the reply may have changed, including from local or remote folder presence, membership and display names, or sharing state. Notices can coalesce; re-read `project.computers` after each one. The cursor is scoped to the open stream; reconnect with `{}`. Uses the shared per-route and global watch limits. |
| `project.move_preview {project_id, workspace_id}` | query | Read the project and destination, its current workspace if any, the Fonsos that come with it, which reporting links end, and what would stop the move. Same callers as `assign_workspace`, including paired desktops and phones. No confirmation or write, and no wait for other computers. The operation's presence in the manifest means `assign_workspace` accepts `crossingLinks` and `planDigest`. |
| `project.remove_preview {project_id, owners?}` | query | Preview registration removal: project, workspace if placed, sharing scope, folder counts by computer, effects, and `plan_digest`. With `owners`, also returns `affected: [{scope, module, computers: [{id, name}], selected_groups}]` and the exact `operator_summary` for the calling device. The digest covers the owner reviews, affected computers and prompt. Open read; does not wait for the writer. |
| `workspace.remove_preview {workspace_id}` | query | Preview workspace removal: workspace, sharing scope, computers with a workspace folder, affected projects (first 200 by name then ID), `projects_total`, effects, and `plan_digest` covering all projects. Open read; does not wait for the writer. |
| `project.remove {project_id, plan_digest, request_key, owners?}` | mutate | Confirm the previewed removal and return `{project_id, workspace_id?, generation, removal_id?}`. With `owners`, one confirmation covers removing the registration and recording exactly the reviewed groups for their modules to delete. The registry does not delete folders or files. Unclaimed Direct, paired Desktop, or paired phone only. |
| `workspace.remove {workspace_id, plan_digest, request_key}` | mutate | Confirm the previewed removal and return `{workspace_id, projects_unplaced, generation}`. Keeps projects registered without a workspace and keeps every folder and file. Same admission as `project.remove`. |
| `project.merge_preview {project_id, into_project_id}` | query | Preview merging the source project into an existing successor. Returns the source as `project`, the successor as `into`, sharing scope, source folder counts by computer, effects, and `plan_digest`. Open read; does not wait for the writer. |
| `project.merge {project_id, into_project_id, plan_digest, request_key}` | mutate | Confirm the previewed merge and return `{project_id, into_project_id, generation}`. Retains aliases under the successor and reassigns folder registrations without moving or deleting files. Same admission as `project.remove`. |
| `project.removals {after_seq?, limit?}` | query | Read `{removals: [{seq, project_id, merged_into?}], next_after_seq}`. Direct and `reserved:magic-context` only. Includes old and new removals, including hub-applied updates; merges carry `merged_into`. Starts at 0 by default; limit defaults to 100 and accepts 1–200 journal rows. Pass `next_after_seq` back to read more. The `project.removals` key in `entorhinal.changes` is a wake hint, not a cursor or an event payload. |
| `project.removed {}` | query | List `{projects: [{project_id, name, removed_at_ms?}]}` of removed project registrations on this computer with their last known names and local removal times, newest first then by `project_id`. An unknown historical time is omitted, not zero. Journal-derived and machine-local; live registrations and workspace-only removals are excluded. Unscoped local Direct, unclaimed paired Desktop, or unclaimed paired phone only. |
| `project.removal_receipt {removal_id}` | query | Read `{removal_id, project_id, removed_at_ms, owners}`. Direct and paired Desktop see all owner entries. A local `reserved:<module>` caller sees only entries for that module. |
| `project.removal_receipts {project_id?}` | query | List `{receipts: [...]}`, optionally for one project, with the same view as `project.removal_receipt`. The `project.removal` key in `entorhinal.changes` advances when a receipt lands; re-read the receipts to discover it. |
| `project.folder_add {request_key, name, source, workspace_id?, project?}` | mutate | Confirm and start a machine-local job to create or clone one project folder. Returns `{job_id}`. |
| `project.folder_job {job_id}` | query | Read the machine-local job state, progress, and outcome. A finished clone waiting to retry stays `registering` and reports `waiting_for: "main_computer"`. The field is optional. |
| `project.folder_jobs_watch {}` | watch | Sends cursor-only `resync` notices after opening and when jobs change; re-read `project.folder_job` after a notice. Uses the shared per-route and global watch limits. |
| `project.folder_cancel {job_id}` | mutate | Confirm cancellation before registration or between attempts when no write is open. Stops Git and removes an unfinished copy, or keeps a finished clone and returns its `path`. Refuses with `folder_job_not_cancellable` while a registration may still take effect. Returns the resulting job status. |
| `resolve_remote` | query | Find the project owning a GitHub repository through its live owned remotes. |
| `resolve_root_key` | query | List local roots mapped to a project's machine-neutral root key. |
| `preview_attach_root` | query | Match a checkout to an existing project and root key without attaching it. |
| `enumerate` | query | List registered projects with workspace assignments, tags and liveness activity. Also available to paired desktops for selecting a folder on the holding computer. Workspace roots and root records carry an opaque `fileId` when the folder can be read. Workspaces with a root also include `approval: {journalSeq, state}`. |
| `journal_tail` | query | Read the newest registry journal entries. |
| `trust` | query | Show the project a path belongs to and each root's identity and approval. |
| `verify` | query | Check registry invariants and replay the journal on a copy, reporting drift without writing. |
| `restore.here {facts?}` | query | Unscoped Direct only, without a presence prompt. Reports `here_now` with live Fonsos made on this computer and, when sharing is disabled, counts of projects, workspaces, and packages. Refuses with `fonso_not_made_here` and the affected Fonso IDs and names if their local origin cannot be proved. A joined computer must have a current view of which computer holds each Fonso, and reports only Fonsos it holds. Fonso IDs and matching names are sorted by ID; for more than 200 Fonsos the inventory returns the first 200 and `ids_sha256` of all sorted IDs, each followed by a newline. |
| `agent.restore_take_check {restore_run}` | query | Unscoped Direct only, without a presence prompt. Requires a verified running joined restore at its check step. Checks the local Fonsos against the confirmed plan and returns `comes_back`, `here_now`, and `skipped_archived` without writing. |
| `agent.restore_take_all {restore_run}` | mutate | Same admission, at the place step. Retires only confirmed Fonsos made here and takes over Fonsos from the lost computer named by the plan. Returns the inventory and the `retired`, `taken`, `already_here`, and `skipped_archived` IDs. Both operations refuse with `run_unknown` when the service cannot verify the step, and `plan_changed` when the live Fonsos no longer match the plan. |
| `get_pack` | query | Read the recorded memory pack and its local availability for `{project_id}` (`ck projects pack show`). |
| `pack_change_preview` | query | `project.pack_change_preview {project_id, name?, version?, domain?}` previews a verified target pack or, with no `name` or `version`, the fallback pack. Omit `domain` to use the current kind, pass a canonical kind name to preview a change, or pass `null` to preview no kind. Combining `domain` with `name` or `version` returns `invalid_params`. The reply keeps `current_pack` so callers can tell when an explicit pack still takes precedence. Magic Context reports how many memories nightly upkeep would skip when it can count them. Direct, app, and paired phone callers can read it without confirmation. |
| `preview_pack_seed` | query | Direct only. List the pack or skip reason for each project in the seed plan and return its `plan_digest`. |
| `register` | mutate | Register a project with or without folders, optionally place it in a workspace, and approve checkouts that can be bound. Admitted from Direct and paired desktop; trusted local Alfonso Desktop can skip the prompt. An unclaimed paired phone can create a project without folders, after confirmation on that phone. |
| `create_workspace {name, requestKey}` | mutate | Create an empty, named workspace and return its generated `workspaceId` and stored `name`. Local Direct, paired desktop, or paired phone, with one confirmation on the asking device. Replay the same request key to get the same reply without a second prompt. |
| `project.register_many` | mutate | Create up to 200 workspaces and register up to 200 projects after one prompt, with an outcome for each. Same admission as `register`; trusted local Alfonso Desktop can skip the prompt. |
| `assign_workspace` | mutate | Move a registered project, optionally creating a named workspace, or clear placement with `workspaceId: null` (omitting `workspaceId` is invalid). Direct confirms when moving live name claims, clearing an existing placement, or ending a reporting link. The local `reserved:prefrontal` relay does not prompt. Paired desktop confirms even otherwise prompt-free assignments. Paired phones confirm moves into existing workspaces on the phone. For an existing destination, `crossingLinks: "end"` with the preview's `planDigest` ends the links in the same write as the move. See **Previewing a project move** below. Clearing refuses `workspace_required` with `detail: {project_id, agent_ids}` (up to 20 IDs in order) while the project has live heads or hirees, and `fleet_not_ready` if sharing is on and a member computer has not advertised support. An already unplaced project returns `noop: true`. |
| `set_workspace_root` | mutate | Set and approve a workspace's root directory in one write, or clear it with `root: null`. Direct confirms a set except on trusted local Alfonso Desktop; Direct clears without Verify it's you. Paired desktop confirms both set and clear. |
| `approve_workspace_root` | mutate | Approve the current root of `{workspaceId}` after confirmation. |
| `approve_workspace_root_confirmed` | mutate | Approve the current root with required `{workspaceId, expected_file_id}` and optional `expected_root` when the `enumerate` `fileId` and any supplied path match. A mismatch refuses `operator_approval_stale` with `detail: {expected, current}` before prompting. Admission is the same as for `approve_workspace_root`, but confirmation cannot be skipped. |
| `unapprove_workspace_root` | mutate | Revoke approval for `{workspaceId}` without changing its root. |
| `set_owned_remotes` | mutate | Replace a root's owned remote names, or reset to `origin` with null. |
| `upgrade_implicit` | mutate | Promote an implicit project to a registered one, keeping its id. |
| `set_pack` | mutate | Set the verified memory pack for `{request_key, project_id, name, version?}`. Direct confirms on the computer; a paired phone confirms on the asking phone. A change to the checked plan during confirmation refuses `operator_approval_stale`. |
| `clear_pack` | mutate | Clear the recorded memory pack for `{request_key, project_id}` to return to the previous choice. Same admission and confirmation as `set_pack`. |
| `set_default_pack` | mutate | Record an eligible signed default for `{request_key, project_id}`, with no Verify it's you and no replacement. |
| `seed_packs` | mutate | Direct only. Confirm the preview identified by `{request_key, plan_digest}` once and report each row. |
| `add_root` | mutate | Add a root to a registered project and approve it if it can be bound. Direct or paired desktop, after Verify it's you; trusted local Desktop can skip Verify it's you. |
| `refresh_root_key` | mutate | Fill a registered root's missing repository key from its current owned remotes, preserving its binding and approval. |
| `attach_root` | mutate | Attach a local folder to an existing project's root key and approve it if it can be bound. |
| `rebind_root` | mutate | Rebind a replaced or unbound folder, keeping its project id; approval is still required. `root_identity_unverifiable` includes `detail: {reason, root}` when the folder or Git identity could not be verified. |
| `remove_root` | mutate | Remove one root, retiring its binding and worker containers. Direct and the executive do not prompt; a paired desktop confirms on the asking computer. |
| `project.relocate_root` | mutate | Replace a registered folder on this computer and approve the destination in one transaction. Direct or unclaimed paired Desktop only, with one required Verify it's you prompt. Refuses automated requests. Advertised by `project-relocate-root/v1`. |
| `move_root_to_new_project` | mutate | Operator only, without Verify it's you: move a checkout and its recorded repository key into a newly registered project, in one shared write. |
| `attach_derived_parent` | mutate | Attach a worker container to a root's current approved binding. |
| `approve_root`, `unapprove_root` | mutate | Approve or withdraw approval of one root's current binding. |
| `approve_root_confirmed` | mutate | Approve one root with exactly `{root, expected_registration_epoch}` when the `enumerate` `registrationEpoch` matches. A mismatch refuses `operator_approval_stale` with `detail: {expected, current}` before prompting. Admission is the same as for `approve_root`, but confirmation cannot be skipped. |
| `approve_project`, `unapprove_project` | mutate | The same for every root of the project a path belongs to; approval refuses unless every root is identified. |
| `approve_projects` | mutate | Approve the remaining roots of up to 100 distinct projects together in one transaction on the target, with one prompt for `ck` or a paired device. Trusted local Alfonso Desktop can skip the prompt. |
| `seed_import` | mutate | Bulk-import registrations from a seed file (recovery). |
| `rebuild` | mutate | Rebuild the derived tables by replaying the journal (recovery). |

#### Previewing a project move

`project.move_preview` returns `project`, `to`, and, for a placed project,
`from`, each with `id` and `name`. `fonsos` lists up to 20 living Fonsos that
come along, heads first and then by name, also with `id` and `name`.
`crossing_links` lists up to 20 links in Fonso ID order as
`{fonso, supervisor, workspace?}`. These fields are display names; `workspace`
is absent if no workspace name is available. The `fonsos_total` and
`crossing_links_total` counts include entries beyond those limits.
`blocked_by` lists up to 10 taken names, as `name_taken_in_workspace` causes
with an English `message` for display if the app does not know the code.
Links that can be ended are not blockers. Empty `blocked_by` means the move
has no name collisions. If the project is already there, `from` equals `to`
and both `crossing_links` and `blocked_by` are empty.

The 64-hex `plan_digest` is a versioned SHA-256 digest that covers the complete
plan, including names and rows beyond the display limits. Pass it as `planDigest`
on `assign_workspace`, alongside the existing camelCase parameters. To end
crossing links, include `crossingLinks: "end"`; it requires `planDigest`, and
neither applies to `workspaceId: null`. A successful move adds
`endedLinks: [{agent_id, supervisor_agent_id}]` only if a link ended. Each of
those Fonsos now reports to you. Repeat a completed move with the same
`requestKey` and arguments for the same reply, without checking the digest
again or showing a second question. Changing the arguments of a keyed,
previewed move refuses `request_key_conflict`.

Without `crossingLinks`, a move with crossing links still refuses
`invalid_supervisor` with `detail: {reason: "supervisor_link_crosses_workspace",
links, causes}`. `links` contains the IDs of all affected Fonsos; the causes
name the first two links and give a count of the rest. A taken name refuses
`name_conflict` with `detail: {agent_id, holder_agent_id, workspace_id, causes}`.
A digest that no longer matches, either before the question or at the write,
refuses `operator_approval_stale` with the current causes, if any. In that case
read a fresh preview rather than retrying the same plan. Both operations use
`not_found` for an unknown project and `unknown_workspace` for a missing
existing destination.

Folder jobs retry `hub_not_ready`, `hub_unavailable`, `identity_log_contended`,
and `hub_write_unsettled` for finished clones, using the same registration request
key. They wait 2, 5, and 15 seconds, then a minute between attempts, for up to 30
minutes. Each attempt checks that the original approval still applies, the path
still identifies the same folder, and the repository does not belong to another
project. On timeout or cancellation between attempts, the status can contain a
`path` without a `project_id`: the folder was kept but not registered.

A registration that may still take effect stays `registering` until its outcome
is known, including across restart. If the retry window ends with the write
still open, `reason: "hub_write_unsettled"` explains why the job is still running.
Restart doesn't start a new registration. If none is open and the checkout was
finished, the job reports `interrupted` and the path of the kept folder. It puts
the folder at the requested path if possible; if it can't, it reports where the
folder was left without replacing anything.

New restores use the stopped `ck-entorhinal restore` command; these two legacy operations check the verified backup's fleet before taking over anything. They return `connect_first` with the backup's remaining fleet computers, `other_group` when placement would displace this computer's fleet, and `in_use` when the backup needs whole-store placement with the module stopped.

After whole-store adoption, the next startup can resume sharing on this
computer's own hub. `ck restore --undo` marks the swap under the same store
lease so startup can resume the earlier list without offering to join the
list that the restored store started. See [sharing after a restore](sharing.md#after-restoring-a-computer-that-was-alone).

Before confirmation, `restore.here` can take `{"facts": {...}}` from the
backup's `entorhinal/plan-facts` entry; the offline equivalent is
`ck-entorhinal restore --here --facts '<JSON object>' --json`. A group that
requires a connection can return `connect_first` with its named computers; a
placement that would displace this computer's group can return `other_group`.
Missing, unreadable, oversized and newer facts are ignored. The facts are only a
hint: `restore --check` decides again with the downloaded store.

A same-fleet placement adds one `projects_need_folder` settings to-do if projects of the returning Fonsos had folders in the backup but have no existing folder on this computer. The row carries up to ten project names and the total count. After takeover, the module tracks only projects of Fonsos that actually returned. It marks the row done when none of those projects still needs a folder: each has an existing folder here, is gone, or no longer has a Fonso here. The watch follows registry changes across restarts and ends on Undo, a later placement, or when the service says the to-do list is gone.

Project removal, project merge and workspace removal previews refuse
`bound_by_live_agent` if a Fonso that still belongs to the registration is
working or archived. The refusal keeps `detail.agent_ids` and adds
`detail.agents: [{agent_id, name, state?}]` for the same first 20 Fonsos, sorted
by ID. Only archived Fonsos have `state: "archived"`. Move or retire a working
Fonso; bring back or retire an archived Fonso. Archiving again does not release
its project. Retirement ends the Fonso's identity but leaves the archive record.

A paired desktop uses the same daemon-stamped federated app route as `add_root`.
Invalid writes are refused before prompting. Confirmation happens on the asking
computer without a trusted-desktop shortcut. Folder paths are interpreted on
the holding computer.

`project.relocate_root` takes `{projectId, fromRoot, toRoot, requestKey?, expectedRegistrationRevision?, confirmToken?, actor?}` and returns `{project, fromRoot, toRoot, replacedRoots, affectedAgents}`. The source matches the stored path without following links; the destination must be an existing canonical directory. Repository ownership is never changed. Submit the source's `registrationRevision` from `enumerate` as `expectedRegistrationRevision` to refuse with `binding_stale` if the registration changed, even when it had no binding. An unproven destination returns `different_target` with a `detail.confirmToken` to submit after reviewing the folder; a changed target returns `different_target_stale`, even if it now matches. Busy sessions or Fonso moves and archives return `root_busy`. Folder-specific refusals identify the argument with `detail.which` and `detail.root`. Retry with the identical `requestKey` and inputs to recover a committed reply without prompting again.

If Agent Coordination is neither configured nor running, Projects relocates the
folder without coordinating chats. Otherwise, Agent Coordination must be ready
and advertise `project-folder-follow/v1`. Projects first calls
`project.folder_check` with the registered source path, even if the old folder is
gone. If chats or local activity block the move, Projects refuses before Verify
it's you. After verification, Projects calls `project.folder_hold` to reserve a
window for the move. Projects commits only while that hold is still valid. If
the hold has less than ten seconds left, Projects tries once more with a fresh
hold key before refusing. The changes feed wakes as soon as the move commits.

When Agent Coordination reports blockers, `chats_cannot_follow` includes
`detail.blocked` and a list of up to eight distinct causes in `detail.causes`.
Relayed causes name `prefrontal` as their module unless they already identify a
module. Other `chats_cannot_follow` replies include one cause and no blocker
details: `agent_coordination_not_running` (`wait`) when discovery or the call
fails, or Agent Coordination is not ready; `agent_coordination_too_old`
(`update`) when the capability is missing; or `project_folder_changing`
(`wait`, module `prefrontal`) when a hold is busy, too short, or expired.

After a successful relocation: If you watch files or Git repositories in the
old folder, set up those watches again for the new folder.

| Root record field (`enumerate`, `resolve`) | Shape | Meaning |
| --- | --- | --- |
| `replacedRoots` | optional string array | Previous registered paths on this computer, oldest first, with no duplicates or current path. At most 16 entries; omitted when empty. |
| `registrationRevision` | string, `enumerate` only | Opaque revision of this registration, including missing or unbound folders. Use it as `expectedRegistrationRevision`; it is not the binding's `registrationEpoch`. |
| `timedOut` | optional boolean | `true` beside `identity: "unverifiable"` when the folder read ran out of time, which can happen when macOS asks for access or a disk is slow or missing; omitted otherwise. |

Project folder jobs are available only on unclaimed Direct and paired desktop
routes, never on a flow, a paired phone, or a Fonso tool. Local Alfonso Desktop
can skip the prompt; other Direct callers confirm on this computer and paired
desktops confirm on the asking computer. Folder add prompts once, naming the
destination and source; registering and approving the checkout does not prompt
again. Identical retries with the same `request_key` return the existing job.
Use a new request key to retry a failed or cancelled job.

New projects require `workspace_id`. With `project: {project_id}`, the project
must be placed and its recorded root key must match the checkout's key. If also
supplied, `workspace_id` must match that placement. The destination is the
workspace's approved folder on the holding computer, joined with the portable
folder `name`. Missing folders refuse `workspace_folder_missing`; existing
destinations refuse `folder_exists`. Jobs do not accept a parent path.

Sources are `{kind: "empty"}`, `{kind: "github", installation_id, repository}`
(numeric installation ID, `owner/repo`), and `{kind: "url", url}` (public
`https://`, no user information). A job reports `state` as `preparing`, `cloning`,
`checking_out`, `registering`, `done`, `failed`, or `cancelled`. Git can supply
optional `received_bytes`, `objects`, and `total_objects` counts. A `done`
job includes `project_id`, `path`, `has_submodules`, and `has_lfs`. A `failed`
job includes a machine-readable `reason` and a `message`. If the Credential
Vault supplies a retry delay for a GitHub installation token refusal, the failed
job includes `retry_after_ms` as a number of milliseconds; otherwise the member
is omitted. Use a new request key when retrying. A registering job
with `hub_write_unsettled` keeps its checkout until registration is settled;
its status can still change after restart, even if it reads `interrupted`.
Cloning from a connected GitHub installation needs no hand-made vault grant:
entorhinal declares `{"exact": "opaque:cortexkit-github", "operation":
"installation_token"}` in its `provider_declarations.claustrum` entry, and the
daemon attests it when entorhinal binds to the vault. After placement,
`ck auth grants --declared` shows `exact opaque:cortexkit-github
installation_token` for entorhinal. Without the declared grant (or an
equivalent hand-made one), GitHub clones fail `installation_not_bound`. See
[projects and roots](projects-and-roots.md) for refusals and cleanup behavior.

To register a rootless project, send `{name, roots: [], workspaceId?}` without
`derivedRootParents`. Pass an existing `workspaceId` to place it immediately,
or omit it and call `assign_workspace` with `workspaceId` and `workspaceName`
to put the first project in a newly named workspace. Each of the two writes
requires its own confirmation from a paired desktop. The Direct confirmation
rules still apply, including the trusted Alfonso Desktop bypass. `register`
and `enumerate` include `rootless: true` for a rootless project and omit
it otherwise. Registration returns empty `roots` and `folderApprovals`;
`enumerate` shows empty `roots` and `rootRecords`. A rooted project with no
local checkout does not get the marker, and historical projects are not
reclassified. `resolve` and the folder-based `context.project` cannot find
rootless projects, but reads by project ID can.

A paired phone may send `register` with an existing `workspaceId`, a new
`workspace: {name}`, or neither. Sending both is `invalid_params`. A missing
existing workspace is `unknown_workspace`; any folder is `write_not_permitted`.
The phone confirms once, naming the project, the workspace if any, and this
computer. A new workspace and its first project commit together, and the reply
includes `projectId` and, when placed, `workspaceId`. Phone `register` refuses
`domain`; use `project.set_domain` after creation to choose a kind.

For phone `register` and `create_workspace`, names are trimmed and must be 1–80
characters without invisible formatting or control characters. `invalid_name`
includes `detail.field` (`name` or `workspace`) and `detail.reason` (`empty`,
`too_long` with `max: 80`, or `characters`).
Names compare without case after trimming. `name_taken` includes
`detail.project_id` (within the chosen workspace, or among unplaced projects)
or `detail.workspace_id` (across all workspaces). These refusals do not prompt.
Use the same `requestKey` and content on a retry to replay the first successful
result without a second prompt. Changing the content returns
`request_key_conflict`. A refusal does not reserve the key.

Each project in `enumerate` includes `sharedRepositories`: a sorted,
deduplicated list of lowercase GitHub `owner/repo` keys reported by another
computer and not already covered by a registered checkout on this computer.
A project can list these repositories even when `roots` is empty. Label keys
are excluded, and a key stops appearing once no other computer reports a
checkout for it. The field is `[]` when no repositories qualify; only older
builds omit it. `resolve_remote` still looks up live owned remotes on this
computer only.

Rootless registration creates no shared root keys. The rootless marker is
permanent: `register` with folders against such a project, `add_root`, and
`attach_root` refuse `project_rootless`. A rooted project never becomes
rootless by losing its last checkout. A shared write carrying the marker
requires every member to advertise `project.rootless` in `shared_ops`; until
then it refuses `peer_build_too_old` with `detail: {op, computers}`.

When `register` does not supply or find a project ID, it still derives the ID
from the exact name and roots. With sharing off, repeating the same rootless
registration reuses the project, unless the derived ID is occupied by a renamed or rooted
project. Supplying a different placement returns `workspace_conflict` rather
than moving the project. With sharing on, a fresh registration with an
occupied derived ID refuses `project_id_occupied` and names the existing
project. A rooted project of the same name can coexist under a different
ID. Registering with an explicit project ID still uses the normal upsert
rules. The separate `projects_register` Fonso tool still requires `dir`.

`project.pack_change_preview` returns `project_id`, `current_pack` and
`target_pack`. Both pack fields use the same identity as `project.get_pack`,
or `null` for an unrecorded pack. Omit `version` to select the newest non-blocked
version; omit both `name` and `version` to preview a clear.

The preview returns `affected` (which can be zero) when Magic Context can count
the active project memories whose categories the resulting pack does not
maintain. A counted clear also returns `default`, as selected by Magic Context
using the project's stored domain (or no domain). A `chosen` default includes
`name`, `version`, and `selected_by` (`bundled_default` or `domain_default`). With
`unresolved` or `conflict`, no pack would keep up the memories, so all active
project memories count as affected. A `conflict` also lists the `candidates`.
Set previews never include `default`.

If the count is unavailable, the preview returns `count_unavailable: {reason}`
without `affected` or `default`. Reasons include `capability_absent`,
`transport_failure`, `timeout`, `manifests_unavailable`, `invalid_reply`, and
`magic_context_refused`. A Magic Context version without clear preview support
returns `clear_not_counted` through this read. The read never changes the project's
recorded pack or asks for Verify it's you. Unknown projects refuse with
`project_unknown`.

A Direct set or clear uses the same preview for its confirmation. An unavailable
count does not prevent the change, and a count is not rechecked at commit. A
`manifest_unreadable` refusal from Magic Context is passed through both to the
preview caller and to the Direct set caller before any confirmation.

`refresh_root_key` takes `{root}` and returns `{projectId, name, root, rootKey,
generation, noop}`. It fills only a missing key; repeating the same refresh is a
no-op. It requires the identity log to be enabled and refuses `identity_log_disabled`,
`remotes_unreadable`, `root_key_unavailable`, `root_key_exists`, or
`root_key_present` rather than replacing an existing different key.

`move_root_to_new_project` takes `{fromProjectId, root, name, actor?}` and
returns `{fromProjectId, projectId, name, root, rootKey, generation}` (plus the
usual `noop: false`). The new project has no workspace and the root is not
approved. Use `ck projects approve <dir>` and
`ck workspaces assign <project-id> <workspace-id>` before creating the project's
head Fonso (its lead Fonso).
The source must retain at least one local root; rename a single-root project
instead. A root outside the source project is refused, and `root_key_in_use`
names another local root if it still carries the same key. Refusals leave the
whole write unapplied. Roots without a recorded key remain unkeyed (`rootKey:
null`).

The journal reuses `remove_root`, `register` and `root_key.assign`. The key
transfer adds `root_key.release` with payload
`{project_id, kind, root_key}`. Like `root_key.assign`, it is visible in
`journal_tail`, never in the Fonso identity feed. Sharing sends one project
delta, not separate remove/register requests. A receiving machine keeps any
checkout registered under the old project but clears its released key; it
does not move that machine's folders to the new project. Ordinary `remove_root`
still retains the project's repository keys.

Tests: `attach_surface_writes_are_attributed_only_to_direct_and_core`,
`ownership_write_admission_and_principal_attribution`,
`rebind_wire_refuses_flow_and_unadmitted_principal_without_binding`,
`carrying_placement_prompts_exactly_and_cached_reply_is_unchanged`.

### Daemon control op

The daemon has no route of its own, so its settings gate reads the registry
through channel-0 control ops that entorhinal lists in its HELLO
`control_ops`. Only the daemon can send them, so there is no principal check.

| Op | Reply |
|---|---|
| `projects.enumerate` | `{op: "projects.enumerate", result}`, where `result` equals a routed `enumerate {}` result (`fileId` and `incarnation` included). It reads on the blocking pool with a 5 s deadline, inside the daemon's 10 s timeout. Before the store opens, or on a failed or slow read, it answers with an ERROR frame. |
| `projects.generation` | `{op: "projects.generation", result: {generation, incarnation}}`, where `generation` and `incarnation` equal those in `projects.enumerate`'s `result`. It reads only the store's journal head on the blocking pool with the same 5 s deadline, with no project enumeration and no folder or root disk stats, so the daemon can poll cheaply for registry changes. Before the store opens, or on a failed or slow read, it answers with an ERROR frame. |

Tests: `projects_enumerate_control_op_matches_routed_enumerate`,
`control_ops_advertises_enumerate_and_generation`,
`control_generation_refuses_before_store_open`,
`projects_generation_matches_enumerate_and_tracks_local_writes`.

## User profile

| Operation | Kind | Who | What it does |
|---|---|---|---|
| `user.get` | query | Direct, `reserved:prefrontal`, `reserved:callosum` | Read the fleet profile, all scoped expertise, and optionally a project's effective expertise. |
| `user.set` | mutate | Core, callosum and trusted Alfonso Desktop without Verify it's you; terminal and Fonso shells after Verify it's you | Set or clear one field, idempotently by request key. |

Both operations refuse flows and all other principals with `caller_forbidden`;
request fields cannot grant access. Callosum excludes `user.set` from its simulator
profile's own allowed-operation list; entorhinal does not distinguish that profile
from a phone profile.
There is no profile CLI command.

`user.get` accepts `{}`, `{"project_id":"pj-…"}`, `{"token":"…"}`, or both
keys. Its result contains `token`, `unchanged:false`, `user`, and `expertise`.
Unset global fields are omitted, never null. Expertise is ordered by scope
(workspaces first, then projects) and id. With `project_id`, an applicable line
also appears as `effective_expertise:{"text":"…","from":{"kind":"…","id":"…"}}`:
the project's own line overrides its placed workspace's. Unknown or implicit
project ids refuse `unknown_project`. A matching token returns only `token` and
`unchanged:true`. Tokens are opaque state digests; a project-context token also
covers effective expertise, so placement changes cannot yield a stale cache hit.
A token is meaningful only for the same request context it came from: reuse it
with the same `project_id`, or with none if the original read was unscoped.

`user.set` accepts `field`, required `value` (null clears), required
`request_key` (1–128 printable ASCII), optional `actor` (audit label, never in
replies), and `scope:{"kind":"workspace|project","id":"…"}` only for expertise.
Fields are `name` (1–64 characters), `address_as` (1–64), `pronouns` (1–32),
`computer_savviness` (integer 1–3), `verbosity` (`concise|balanced|verbose`),
`time_zone` (1–64), and `expertise` (1–300). Actor is 1–128 characters. Text is
trimmed and must be nonempty; controls, newlines, tabs, Unicode line separators,
bidi overrides and isolates are refused. Limits count Unicode characters, not bytes.

`time_zone` is person-level and global, returned inside `user` beside the other
global fields and omitted when unset. Local sets require an IANA name in the
bundled time zone database, including `UTC`, `Etc/GMT+3` and aliases such as
`US/Pacific`. Trimming preserves the exact name and casing without
canonicalization; unknown names refuse `invalid_value`. Null clears it.
Shared entries and join snapshots validate only the name's grammar: 1–64 ASCII
letters, digits, `/`, `_`, `+` or `-`, with no empty slash-separated path parts.
They never consult the receiving computer's time zone database, so an older
database cannot interrupt catch-up of a zone added on another computer.

Scopes must exist; implicit project ids refuse `unknown_scope`. Scope removal
cascades to expertise in the same transaction on either machine. A successful
set returns the same shape as an unscoped get. Repeating a request key with the
same body returns the original reply; another body refuses `request_key_reused`.
A no-op leaves the token unchanged. Bad shapes, unknown fields or global-field
scopes refuse `invalid_request`; bad values refuse `invalid_value`.

Direct writes validate before asking the daemon to confirm, hold no store/writer
lock during confirmation, then revalidate and apply. The summary names the field,
exact scope and new value or `clear`; summaries over 200 characters refuse
`operator_summary_too_long`, never truncate. The usual Verify it's you
refusals apply. Longer values can be relayed
through core or callosum.

The two shared tables travel through the identity log as `user.set` entries and
join snapshots; sharing off keeps writes local. They participate in verify and
rebuild but never appear in `agent.changes` or project `journal_tail`. The log
retains earlier values after clearing, and its hosted entries are encrypted.
Time zones use the existing `user.set` field/value entry envelope; entries for
other fields keep their original bytes. Older readers refuse an unknown field,
so deploy readers that understand `time_zone` before publishing writes to it.
Published handler-generated samples: [user-profile-v1](../test-vectors/user-profile-v1/README.md).

## Memory context

[Memory context v1](memory-context.md) defines project domains, coherent reads,
the membership digest and fleet upgrade order.

| Operation | Kind | Who | What it does |
|---|---|---|---|
| `project.set_domain` | mutate | Direct after Verify it's you, executive, or paired phone after Verify it's you on the phone | Set or clear a project's opaque memory domain. If the approval no longer matches at commit, refuses `operator_approval_stale`. |
| `project.get_domain {project_id}` | query | any | Read `{project_id, domain}` from the local read connection. `domain` is null when unset; an unknown project refuses `project_unknown`. |
| `project.kinds {}` | query | any | List `{kinds: [{domain, default_pack?: {name}, title?, summary?, sources}]}`, sorted by domain and deduplicated. Sources are `defaults` (the held signed `@cortexkit` defaults, which also supplies `default_pack`) and `installed` (a locally available, digest-verified project-role manifest that names the domain in `body.serves`). Display-only `title` and `summary` are present only when the held signed defaults supply them for that domain. An installed pack is recorded in `project_pack` or `catalog_pin`; an unrecorded download does not count. The read never waits for the writer or contacts the registry. |
| `project.preview_kind_seed {}` | query | Direct only | List live projects with no kind and return a `plan_digest` for the displayed plan. |
| `project.seed_kinds {request_key, domain, plan_digest}` | mutate | Direct after Verify it's you only | Refuse a stale preview before prompting. If there is work, ask for Verify it's you once, emit one ordinary `project.set_domain` write per eligible project, and report rows skipped because their kind was set in the meantime. Retrying the same request returns its recorded result. |
| `context.project` | query | any | Resolve a folder and read its memory policy, membership digest and stamp in one snapshot. With `include_unmanaged: true`, an unmanaged match returns its local project ID and `unmanaged: true`, without workspace, domain, or project pack. |
| `context.session` | query | any | Read Fonso resolution, memory/persona pins, catalog generations, whereabouts and stamp in one snapshot. |
| `catalog.defaults {}` | query | any | Read the held, verified `@cortexkit` defaults statement from the local read connection, without contacting the registry. Returns `{registry, seq, issued_at, defaults: [{domain, pack}]}` sorted by domain, or `{registry: null, defaults: []}` when no statement is held. |
| `catalog.available {kinds?, after?, limit?}` | query | unscoped `reserved:prefrontal` and `Direct` only (`caller_forbidden` otherwise, including flow-scoped routes) | Cached public `/v1/browse` discovery from machine-local SQLite, never contacting the registry inline. Before the first fetch returns `{ready: false, packages: []}`. Once ready, returns `{ready: true, revision, read_at_ms, packages: [{name, version, kind, title?, summary, publisher, first_party, installed}], next?}` sorted by `name`: it returns only root-installable `first_party == true` and `publisher == "@cortexkit"` rows (excluding `role` packages), `memory-profile` rows only with `memory_role == "project"`, and `ability` rows whose `platforms` array (when present) contains this computer's platform. `installed` is true iff `name` is in `catalog_install_pin`; `title` is omitted when absent; `next` is the last returned `name` when more rows follow. `kinds` (if present) is a non-empty subset of `skill`, `flow`, `persona`, `memory-profile`, `plugin`, `ability`; `after` (if present) is a non-empty exclusive `name` cursor; `limit` is 1..=200 (default 100); unknown fields or invalid values refuse `invalid_request`. `revision` is SHA-256 over the snapshot `content_digest` and sorted install-pin `(name, version)` pairs, so unchanged 304 refreshes keep it stable and it is shared by pages of one snapshot. A missing or stale (`>=` 1 hour) cache triggers a non-blocking single-flight background refresh with a 60 s attempt cooldown; a separate poller refreshes hourly. These unsigned rows are never read by install, review, trust, or permission paths. See [public catalog discovery](catalog.md#public-catalog-discovery-cache-catalogavailable). |
| `catalog.read_blob {sha256, offset, length}` | query | reserved catalog consumer | Read a chunk of a verified stored archive or manifest. Returns `{bytes, offset, total}` with standard-base64 bytes. |
| `catalog.read_member {archive_sha256, path, offset?, length?}` | query | reserved catalog consumer | Read a chunk of an inventory-listed file from a verified stored archive. Same reply as `catalog.read_blob`; defaults to offset `0` and length `1,048,576`. |

Direct `register` also asks for Verify it's you when a supplied domain differs from
the stored value (including a new project's first domain). Omission or the same
domain needs no domain confirmation. When registration also moves Fonsos' name
claims between workspaces, one confirmation covers both changes, without a
prompt on a trusted Alfonso Desktop route.

A paired phone may set or clear the kind and pack through `project.set_domain`,
`project.set_pack` and `project.clear_pack`. The route must be `reserved:callosum`
with a daemon-stamped federated `phone` scope, without a Fonso or flow claim.
Each change asks for confirmation with the same summary as on the computer.
An already-committed request replays its receipt without Verify it's you, and a
verified pack no-op does not prompt.

## Fonsos

Fonso identity begins in the executive and is imported once
(`agent.import`). Until then every identity write and session registration
refuses `authority_not_cut_over`, before any prompt. After that:

- `agent.create`, `agent.rename`, `agent.update_tag`, `agent.set_labels`,
  and `agent.set_avatar` are admitted from the executive and trusted Alfonso
  Desktop without Verify it's you. The terminal (`ck`) and Fonso shells still prompt.
  A Direct write that would fail anyway is refused before confirmation. The avatar
  prompt reads `Change the avatar of "<name>" to <type>?` and uses the Fonso ID if
  the name does not fit. If the Fonso changes while the prompt is open, the write
  refuses with `operator_approval_stale`; try again.
- `agent.dispose` is admitted from the executive without Verify it's you, or from
  Direct after Verify it's you, including on trusted Alfonso Desktop.
- `agent.set_supervisor` is admitted from the executive without Verify it's you, or
  from Direct after Verify it's you, including on trusted Alfonso Desktop.
  Its success reply echoes `supervisor_agent_id` (null when cleared), with the
  usual generation and incarnation. It refuses `invalid_supervisor` for an
  invalid role, target, or workspace and `supervisor_cycle` for a cycle. On a
  shared hub it refuses `fleet_not_ready` with `detail.computers` until every
  member computer advertises that it can apply the change.
- Retirement, merge and archive refuse `has_reports` with `detail.reports`
  (live project and workspace head IDs) while a workspace head has reports.
  Hirees do not block these operations on their project head.
- Only a confirmed single Direct `agent.dispose` reports its ended mail assignments to Approvals; batch and relayed retirements do not.
- `agent.merge` and `agent.import` are admitted from the executive only.
  `agent.set_github_identity` is also admitted from the Credential Vault
  (`reserved:claustrum`), with the limits in its row below. For these three
  operations, Direct gets
  `direct_identity_write_not_admitted`; others `write_not_permitted`.
- `agent.dispose_many {request_key, agent_ids, actor?}` is Direct only, with one
  Verify it's you for up to 50 Fonsos. The batch refuses an empty list,
  unknown ids, or duplicate ids before prompting. It reports retired or merged
  Fonsos as `already retired`; if none are live, it does not prompt or write.
  Each new retirement writes a standard `agent.dispose` entry with request key
  `<batch key>:<agent_id>`. If an unfinished Fonso changes after approval, the
  batch stops with `operator_approval_stale`. Rerun with a fresh key and the same
  ids to confirm only the Fonsos that are still live. A `has_reports` refusal
  for a batch entry lists the reports in `detail.cause.reports`.
- `agent.repair_workspaces` is Direct only, after Verify it's you
  (`direct_caller_required` otherwise).
- `agent.apply_avatar_manifest` is also Direct only, after one Verify it's you for
  the batch. An all-skipped seed-only run succeeds without Verify it's you or writing.
  Request fields are `entries` (the owner's exact per-Fonso manifest objects),
  `replace` (default false), `request_key`, and optional `actor`. The read-only
  `agent.preview_avatar_manifest` takes only `entries` and optional `replace`.
  All entries validate before approval, and the writer re-plans and checks the
  approved plan before applying anything. Each change uses its own transaction,
  standard `agent.set_avatar` shared entry, and `<batch key>:<agent_id>` request
  key, so replicas need no new identity entry type. Interrupted batches report
  written and remaining Fonsos; retries replay completed entries and confirm the
  remaining writes once. Completed batches and all-skipped runs need no prompt.
- Writes carry a request key. A retry with the same key returns the stored
  reply without Verify it's you again.

[agents.md](agents.md) is the operator guide.

| Operation | Kind | What it does |
|---|---|---|
| `agent.resolve` | query | One Fonso by id, including retired and merged Fonsos. |
| `agent.resolve_name` | query | A Fonso by name within a workspace or the global namespace. |
| `agent.list` | query | Fonsos filtered by role, project or workspace, paged by Fonso id. |
| `agent.peer_roster` | query | A workspace's live heads: its workspace head and its projects' heads. |
| `agent.avatar_read` | query | The avatars of up to 64 Fonsos. Each entry includes a `fingerprint` computed from the returned avatar; it equals `avatar.fingerprint` in `agent.fleet_identity` for the same stored avatar. |
| `agent.github_identity` | query | The GitHub identity bound to a Fonso; it names credentials and holds none. |
| `agent.fleet_identity` | query | Live Fonsos with their project and workspace placement. |
| `agent.snapshot` | query | Every Fonso and name claim at one generation, to seed a copy. |
| `agent.changes` | query | Identity changes after a cursor, optionally waiting up to 25 seconds for the next one. |
| `agent.preview_repair_workspaces` | query | Preview what `agent.repair_workspaces` would change, including any refusal. |
| `agent.preview_avatar_manifest` | query | Validate and preview an avatar manifest, whose genomes come from the avatar owner's export tool, listing each Fonso by name. Without `replace`, Fonsos that already have an avatar are listed as skipped. |
| `agent.create` | mutate | Create a Fonso. `reserved:prefrontal` can include `install: {review_id, review_digest, approval, selections?}` from `catalog.hire_prepare`. Use `approval: {ask_id}` for a hire ask or `approval: {app: true}` for app approval; legacy `install.ask_id` is accepted instead of `approval`. For a v2 review, use `install: {review_id, review_digest, selections?, requested_by?}` with no approval marker. Send `requested_by: {agent_id}` for a hire proposed by a Fonso; omit it when Prefrontal relays the person's own hire. The presence and value of `requested_by` must match the v2 review, and the same rechecks as `catalog.review_apply` run. A person's approval requires computer confirmation for picks or packages that are not root-certified. For either review version, an explicit `agent_id` must match the review, and the create must use the reviewed `project_id` or `role: "workspace_head"` with the reviewed `workspace_id` and no `project_id`. A mismatch refuses `invalid_request` with nothing written. Success adds `install: {state: "installed", package, version, generation}`. An identical retry resumes a failed install or prefetch; see the [hire error table](catalog.md#create-with-install-errors). A server configured to retire legacy reviews refuses the old `approval`/`ask_id` form with `review_required`. An `avatar` object must include `type` and `version`; a missing or null `version` refuses `invalid_request`, naming the field. |
| `agent.rename` | mutate | Rename a Fonso. |
| `agent.update_tag` | mutate | Change a Fonso's tag. |
| `agent.set_labels` | mutate | Replace a Fonso's labels. |
| `agent.set_avatar` | mutate | Set a Fonso's avatar. `version` is required: a missing or null `version` refuses `invalid_request`, naming the field. Supported types are `creature.classic` and the wild family (`creature.wild`, `creature.wild-plus`, `creature.sprouts`, `creature.pixel-critters`, `creature.knitted-toys`, `creature.small-robots`, `creature.drawn-heads`, `creature.folded-paper`, `creature.abstract`). Avatars recorded before versions existed still replay and read back without a `version`. |
| `agent.set_github_identity {agent_id, github_identity, request_key, replace_app_id?, expected_app_id?, actor?}` | mutate | The executive can bind or clear a Fonso's GitHub identity. Without a precondition, the Credential Vault can only set a `kind: "app"` identity on a live Fonso, and only if the identity is unset or has the same `app_id`. Either caller can add a precondition: `replace_app_id` with an App identity requires the current App to be that one or already the new one; `expected_app_id` with `github_identity: null` requires the current App to be that one or the identity to be unset already. Any other current identity refuses `github_identity_conflict` with `detail: {agent_id, current_kind, current_app_id?}`, where `current_kind` is `none`, `app` or `user_token`. A precondition that doesn't fit the requested identity, isn't positive, or is combined with the other refuses `invalid_request`. A `user_token`, or a `null` without `expected_app_id`, from the vault refuses `caller_forbidden`. Preconditions are not recorded in the journal or `agent.changes`. Vault successes return `changed`; `false` means the binding was already identical and neither the journal nor the hub was written. |
| `agent.set_supervisor {agent_id, supervisor_agent_id, request_key}` | mutate | Set or clear a head's supervisor; use explicit `null` to clear. The change feed records `agent.set_supervisor` with the full after-image. |
| `agent.dispose` | mutate | Retire a Fonso; its id stays reserved. |
| `agent.dispose_many` | mutate | Retire several live Fonsos with one confirmation; report already-retired Fonsos without writing. |
| `agent.merge` | mutate | Merge one Fonso into another and retire the source. |
| `agent.import` | mutate | Import the executive's Fonso registry once. |
| `agent.repair_workspaces` | mutate | Clear stored workspaces on heads and hirees and move their live name claims to their project's workspace. |
| `agent.apply_avatar_manifest` | mutate | Seed or replace owner-minted avatars with one confirmation and resumable per-Fonso writes. Each entry must include `avatar_version`; a missing or null version refuses `invalid_request`. |

Tests: `agent_principal_matrix_precedes_decode_keys_and_cached_replies_before_and_after_cutover`,
`every_agent_mutation_is_flow_refused_for_every_principal_before_and_after_cutover`,
`all_reads_are_open_to_every_principal_before_and_after_cutover`,
`confirmed_direct_create_commits_with_the_exact_summary_and_route`,
`prechecks_replay_and_domain_refusals_do_not_wait_for_writer_or_prompt`,
`repair_preview_is_open_and_cutover_refusal_precedes_confirmation`.

## Fonso tools and permissions

The tools (`projects_create_workspace`, `projects_register` and
`catalog_install`) are served through `tool-provider/v1`, with the caller
taken from the daemon's scope stamp. Their rules are in
[consent-contract.md](consent-contract.md).
`tool.catalog` accepts `params.tools` to select enabled tools and `params.direct` to limit which of those tools are offered directly to the model.
`catalog_install {package, version?}` is available to all live Fonso roles and
installs only for the calling Fonso. It waits for preparation and consent within
the call deadline; identical arguments resume the same plan and card.
See [catalog.md](catalog.md#fonso-tools-and-consumer-protocol)
for schemas, consumer kinds, refusals, idempotence and capability-token declarations.

When Approvals (`cingulate`) advertises `card-words/v1` in its provided
capabilities, these tools send both the English card and a `words` description
of its texts, so an app can display the card in the person's language. The card
stays in English if any text cannot be described, the description exceeds
262,144 JSON bytes, or the full request would exceed 1,310,720 bytes. A refusal
of a filing with `words` is logged and retried once without `words` under the
same `dedup_key`. Retries with an unknown outcome only look for the original card.
The words are never part of the approval evidence, plan digests, or answers.
See the [filing samples and phrases](../test-vectors/card-words-v1/).

All Fonso tool replies use legacy JSON and are checked against the tool-provider
limit of 65,536 model-visible bytes before sending. Oversized replies refuse with
`tool_result_too_large`; they are never silently shortened. Refusals' messages obey
the same limit. Write inputs are bounded before consent and revalidated before
commit, so their complete success replies fit with room to spare. The encoder
also checks writes as a safety net and logs a warning naming the tool if that
bound is ever violated.

For tool writes, workspace and project names are at most 1,024 UTF-8 bytes
(workspace names are measured after trimming). A registered root is at most
4,096 bytes, matching the session `project_root` limit. Workspace/project ids
retain their existing 512-byte identity limit. If the root's path-derived
project ID is already an alias for a registered project, that project's ID
must also fit 512 bytes because the collision warning includes it. These additional tool-only size
checks refuse `invalid_request` before a consent card or mutation. Existing
identity validation codes still apply.
Existing records and management reads are not shortened or rewritten.
A cached outcome stored before these caps could in principle still exceed the
limit on replay; the safety guard and tool-naming warning also cover that path.

| Operation | Kind | Who | What it does |
|---|---|---|---|
| `permissions.list {agent_id?}` | query | Direct, `reserved:cingulate` | List live grants on this machine. |
| `permissions.revoke {id}` | mutate | Direct, `reserved:cingulate` | Revoke a grant without Verify it's you. |
| `agent.audit_list {since_ms?, limit?, cursor?}` | query | Direct, `reserved:callosum` | Page the local audit of Fonso tool writes. |
| `catalog.agent_generation {agent_id}` | retired | — | Use `catalog.install_generation`. |
| `catalog.ack_activation {agent_id, generation_id}` | retired | — | Use `catalog.ack_activation {target: "install", generation}`. |
| `catalog.card_status {card_id}` | query | Reserved modules | Read the state, subject and per-consumer facts of a local install card or app, computer-install or hire review. Basal and Prefrontal retain access to all local proofs; other modules see `unknown` unless the proof includes their facts or picks. For a hire, send the review id, not the hire ask id. An unapproved review is `pending` until it expires. Approved and declined replies include the answer time. Only the consumer that supplied the picks sees the stored `picks_digest` in every state and, on approval, `selections` keyed by its module id. If the person signed permissions for its picks, it also gets `grant_containers: [{grant_id, section, container_b64url}]`, with `grant_publish_pending: true` while Approvals doesn't have the permissions of an applied review yet. Basal does not receive picks. An unknown or foreign id returns only `state: "unknown"`. |

Refusals: `permissions_operator_required`, `audit_operator_required`,
`direct_caller_required`, `caller_forbidden`. These permission and catalog reads
are not open to every caller.

For `grant-revoke/v1`, entorhinal reads
`ck.{acct}.event.cingulate.grant_revoke.v1.entorhinal` on `m_entorhinal_revokes`
and publishes `{revoke_id, grant_id, outcome, applied_at_ms}` to
`ck.{acct}.event.entorhinal.grant_revoke_applied.v1.cingulate` before acknowledging
the revoke. The direct `permissions.revoke` operation is unchanged. See the
[consent contract](consent-contract.md#5-grants) for outcomes and startup behavior
and [served confirmations](../test-vectors/grant-revoke-v1/) for the event bodies.

## Assigned mail

The verified local operator app and the person's own proven paired phone can
call `mail.assignments_read {agent_id}` and `mail.assignments_watch {agent_id}`.
The watch signals when to read again. Use `mail.prepare {agent_id, change}` to
review a change, `mail.commit {review_id, digest, request_id}` to save it, and
`mail.result {request_id}` to recover a lost reply. A review and its result stay
with the same app or phone and the computer that took the request. When a check
is needed, a phone answers Verify it's you on that phone. Assign an address on
the computer whose mail source has it; a removal does not need that source or
another check, but still needs current shared authority when sharing is enabled.

When Approvals offers `history-given/v1` and `history-removals/v1`, the history
shows assignment, removal, both sides of a move, and rule widening. A saved
change does not wait for Approvals. History contains a count, not the address or
the rule. Lifting a limit is not a new permission and does not appear there.

### Restoring wider mail access

The verified local operator app can call `mail.prepare` with
`{agent_id, change: {kind: "lift_limit"}}` to review lifting a Fonso's shared
Gmail and Apple Mail limit. A phone may offer this change only if it can explain
the effect separately for each computer, by name. Preparation refuses `not_restricted` if no limit
applies and `assignments_present` (with `detail.addresses`) if any address
remains assigned, including a pending assignment on another computer.

`mail.commit {review_id, digest, request_id}` requires operator presence for
the exact review. A successful commit records `limit.restricted: false` at a
higher restriction revision, with `limit.active` and `limit.waiting` reporting
computer confirmation. `mail.result {request_id}` recovers the original result
after a lost reply. Lifting the limit does not grant any provider permission.

`mail.lift_limit` is a shared log operation under `mail.assignments`, not a
callable method. `mail.restrictions` and `mail.access` retain the explicit
unrestricted row at the new revision. A later assignment requires confirmation
of a newer restriction revision before it can activate.

### Ending all assigned addresses

Use `mail.prepare {agent_id, change: {kind: "end_all", lift_limit: bool}}`
and commit that review in the usual way. Both fields in `change` are required.
The review lists the addresses that will end, including pending ones, in
`assignments` (`assignment_id`, `revision`, `address`, `source`, `computer_id`).
Its `limit` shows the resulting restriction and computer confirmation progress.

With `lift_limit: false`, the Fonso keeps the mail limit, but has no assigned
addresses left. This removal does not need operator presence or a reachable
mail source. If there are no addresses to remove, preparation returns
`changed_since_review`. With `lift_limit: true`, the Fonso can use all mail
again wherever already permitted. That review always requires operator presence,
even with no addresses left, and preparation returns `not_restricted` if no
limit applies.

The commit removes exactly the reviewed rows and applies any lift together in
one shared `mail.end_all` entry. If the rows change before saving, the commit
returns `changed_since_review` and removes nothing. All joined computers must
advertise `mail.end_all` support; `too_old` identifies an unsupported computer
by ID and name. The done reply has `assignments` with the removed IDs and
revisions (`state: "removed"`, `removed: true`) and the resulting `limit`.
Approvals can show one removal for each address that ended.

## Hub moves

| Operation | Kind | Who | What it does |
|---|---|---|---|
| `hub.admit_move {request_key, target_machine_id?}` | mutate | Direct or unscoped local `reserved:callosum`, no Verify it's you | Fence new Fonso moves and archives before changing the hub. A same-fleet or legacy move without an earlier committed hold returns `{admitted: true, hold_until_ms}` for 30 minutes. A cross-fleet move or a move superseding a committed hold returns `{admitted: true, persistent: true}` instead. A matching replay of an active request returns its original reply. A used or aborted key or changed target returns `request_key_reused`. An active uncommitted hold or leave reservation returns `hub_move_held` (only a timed hold includes `detail.hold_until_ms`). May also refuse `agent_move_open` with `detail.moves` or `backfill_incomplete`. |
| `hub.cancel_move {request_key?}` | mutate | Direct or unscoped local `reserved:callosum`, no Verify it's you | Direct can clear timed holds, optionally by key. Only Callosum can abort an uncommitted persistent hold, and only by matching key. Callosum must supply a key; an abort records that key even if admission has not arrived yet. Replies `{cleared: true}` if the hold was removed, `{cleared: false}` if no matching hold was cleared, refuses `hub_move_held` if the caller cannot cancel the active persistent hold, or `join_not_cancellable` for a committed key. |
| `hub.move_committed {request_key, target_hub_id?}` | mutate | unscoped local `reserved:callosum` | Durably commit the matching persistent hold and reply `{}` without waiting for the bus. Supply the target hub ID when known. A committed request without a target stays held until the same key is refined to a specific target. Replaying a refinement is safe; changing or unsetting a bound target returns `request_key_reused`. An aborted key also returns `request_key_reused`. |
| `hub.move_status {}` | query | any | Read `{installed_hub_id, state, moves_held, hold_until_ms?, cause?}` locally. State is `installed`, `seeding`, `fenced`, `backfill_incomplete`, or `join_pending`; `hold_until_ms` is present only for a timed hold. When `state` is `fenced` and the cause is known, `cause` is `lists_parted` (lists diverged after a common start), `bucket_reset` (hub list emptied or replaced while not seeding), `log_gap` (missing log entries), `signature_invalid` (signature or membership episode could not be verified), or `record_unreadable` (an entry could not be decoded or applied). `cause` is omitted when unclear or unknown, is never `null`, and is omitted on every non-fenced state. |
| `hub.members {}` | query | `reserved:callosum` or `Direct`; no flow scope | Read `{members, this_machine_id?, installed_hub_id?, verified_through?, stale}` from the local cache without contacting the hub or waiting for the writer. Members are sorted by `machine_id`; each has `key: {pub?, version?, history: [{pub, version}]}`, `writer_episode`, `removed`, and `on_roster`. |
| `hub.join_report {}` | query | any | Preview the merge into a different fleet without replacing the live registry. Replies with a report digest, plain-text summary, computer names, Fonso and project mappings, workspace merges, the profile difference, dropped pins, `staying` and `residence`. Only Fonsos this computer holds join: the split comes from the old fleet's last verified residence in the claim cache (the view behind `agent.where`). Every other live Fonso is listed in `staying: [{agent_id, name, holder, holder_name}]` and stays in the old fleet. `residence` is `{revision, read_at_ms}` for the newest verified residence record the split used, or null. A Fonso id the selected fleet already knows is a returning Fonso (`returning: true`): the fleet's row stands, and its residence is claimed again if this computer holds it. An empty registry with no Fonsos staying behind joins without review and reports `done`. |
| `hub.join_apply {report_digest}` | mutate | Direct, Verify it's you | Confirm a specific report, then re-check it and resume the durable join. Replies `{id_changes: [...]}`: `{kind: "project" \| "agent", old_id, new_id}` for mapped ids, and `{kind: "agent_name", agent_id, old_name, new_name}` for a Fonso renamed during apply because a fleet computer took its name after the review. |
| `hub.reconcile_report {}` | query | unscoped Direct | Review a `lists_parted` or `hub_log_gap` fence on the connected hub, which need not be the installed hub. The reply includes the common prefix, branch hashes, named subjects and writers, actions, Fonso collision renames, surviving-branch `hub_added`, blockers, witnesses and the `report_digest`. `items` holds the changes that a person can read or decide on. `automatic` holds the rows that settle themselves, such as folder records, which a reader can leave out. The blocker `computers_too_old` names `computers` that can't read one of the changes yet, with a `message` to show. It includes `permission_recovery` when Callosum can report its status. Preview does not prompt or change the live registry. |
| `hub.reconcile_apply {report_digest, choices?}` | mutate | unscoped Direct, Verify it's you | Before prompting, requires that Callosum advertise `permission-recovery/v1` and that permission consumers are durably paused for the incident. After confirmation, revalidates the report and sends Callosum the recovery ID and witness list. Once Callosum acknowledges the start, keeps a durable backup and returns `running`; catch-up handles registry replay. |
| `hub.reconcile_status {}` | query | Direct and paired apps | Read the local incident, replay progress, backup path, errors and completed Fonso renames. Poll until `done` or `failed`. When the registry is recovered but Callosum has not confirmed that permission recovery finished, reports `waiting_permissions`. |
| `hub.recovery_publish {incident_id, recovery_id, kind, body, check_only?, total_bytes_needed?}` | mutate | unscoped local `reserved:callosum` | Create this witness's signed `page`, `receipt` or `done`. Replies exactly `{}` after confirmation that the record is in the bucket. `check_only: true` replies `{signed_bytes, remaining_kv_bytes}` without saving the submitted body. |
| `hub.recovery_read {incident_id, recovery_id, signer, index?}` | query | unscoped local `reserved:callosum` | Replies exactly `{"body":…}` for a verified page at `index`, or the verified receipt when `index` is omitted. Otherwise refuses `not_ready`. |
| `hub.recovery_witness {incident_id, recovery_id, signer}` | query | unscoped local `reserved:callosum` | Replies `{state, receipt_state, done, applied_log_position, recovery_revision}`. State is `active_member`, `verified_removed` (also includes `removal_log_position` and `removal_entry_id`), `not_admitted`, or `unknown`. Receipt state is `absent`, `partial`, `verified`, or `unknown`; `done` is a boolean and the positions and revision are JSON numbers. |
| `hub.recovery_outgoing {peer_machine_id, cursor?}` | query | unscoped local `reserved:callosum` | Replies `{fleet_id, hub_id, envelopes_b64url, next_cursor?}` in key order, at most ten envelopes and 256 KiB. Only an active peer is admitted; an expired cursor requires restarting the listing. |
| `hub.recovery_ingest_envelope {peer_machine_id, envelope_b64url}` | mutate | unscoped local `reserved:callosum` | Verifies the author and saves the relayed envelope before replying exactly `{}`. Publication resumes if the hub is unavailable; a duplicate does not change the revision. |
| `hub.recovery_watch {}` | watch | unscoped local `reserved:callosum` | Emits `{revision}` as a decimal string, initially and when verified recovery records change. |
| `hub.join_cancel {}` | mutate | Direct, Verify it's you | Withdraw a confirmed join that is still at checkpoint 0, before key adoption or any reset. The prompt uses computer names from the saved report. Releases the selected fleet's held keys and returns to `join_pending`. Replies `{cancelled: true, hub_id}`. |
| `hub.join_status {}` | query | any | Read `{state, hub_id, id_changes, done_at_ms?}` locally. States: `none`, `join_pending`, `applying`, `done`. The completed result survives restart. |
| `hub.join_history {restored_from?}` | query | same as `hub.join_status` | Read `{joins: [{seq, hub_id, id_changes, done_at_ms}], incarnation}` locally. Includes every completed join in sequence order, even with no id changes. `incarnation` identifies the running module instance, not the history. With `restored_from: true`, also returns `restored_from: [{machine_id, joins}]` for restored computers, with the same join fields and ordering, or `[]` if no history is available. The member is omitted when the option is absent or false. For pending joins, use `hub.join_status`. |
| `hub.leave_preview {}` | query | unscoped local `reserved:callosum` | Read `{join_id, hub_id, installed_hub_id, fleet_id?}` without writing. An ordinary unapplied join requires an installed fleet whose only applied member is this computer. A split-history fence for a different selected hub can also be withdrawn, regardless of member count, if neither a join nor reconciliation is in progress. That preview omits `fleet_id`. A committed switch to a configured but unreachable hub can be canceled without knowing its fleet. If the local bus does not name a hub, returns retryable `hub_not_ready`. |
| `hub.leave_prepare {request_key, join_id, hub_id, installed_hub_id, fleet_id?}` | mutate | unscoped local `reserved:callosum` | Reserve the exact preview after verifying the vault still uses the original fleet. Omit `fleet_id` only when preview omitted it; null is invalid. Replies `{reservation_id, installed_hub_id}`. Blocks applying or canceling the pending join, admitting another hub move, and previewing another leave. The reservation does not expire. |
| `hub.leave_finalize {request_key, reservation_id}` | mutate | unscoped local `reserved:callosum` | Verify the bus serves the original hub and withdraw the unapplied join, releasing preview keys if present. For a split-history fence, end the incident without dropping any fleet keys. If the bus has not returned, replies with retryable `hub_not_ready` and preserves the reservation. After durable finalization, repeated requests return `{}`. |
| `hub.leave_abort {request_key}` | mutate | unscoped local `reserved:callosum` | Record the abort and release any matching reservation. Repeated aborts return `{}`; a delayed prepare on that key returns `request_key_reused`. A finalized key returns `join_not_cancellable`. |

The `hub-move-callosum/v1` capability advertises local Callosum writes and
request-key cancellation. The `entorhinal/hub-move` share still exposes only
`hub.move_status` to paired computers; federated routes cannot admit or cancel holds.

The module declares `permission-recovery/v1` so Connected Devices can enable
recovery across computers. The recovery routes are internal to its live local
registration, not shared with paired devices. Publication checks request shape (`invalid_params`),
the recorded hold and start (`recovery_unknown`), witness and record scope
(`recovery_scope_mismatch`), the create-only key (`recovery_conflict`), the
signed-envelope limit (`recovery_envelope_too_large`), and the reserved bucket
space (`recovery_capacity`), in that order. A lost hub connection returns
`hub_not_ready`; repeating the same request reuses the saved envelope. A
settled page or a key with a delete marker succeeds without creating anything.
After local cleaning, removed pages read as `not_ready`, but previously
verified receipts and `done` remain available until expiry. See
[permission recovery evidence](hub-log-contract.md#permission-recovery-evidence).

With `hub-admit-target/v1`, omitting `target_machine_id` keeps legacy admission;
explicit `null` means a cross-fleet join. A supplied machine ID must be 32
lowercase hexadecimal digits. Only this computer or a verified, active member
of its applied hub log is same-fleet. Pairing alone does not count. A cross-fleet
admission with a live Fonso archived on this computer returns
`join_archived_agents_present`, with the same `detail.agents: [{agent_id, name}]`
as join review. `join_agent_archived_in_fleet` lists Fonsos archived in the selected
fleet in the same shape.

`hub.admit_move` refuses `recovery_open` for the current hub during permission
recovery if the target is this computer, a current member, or unnamed. A move
to a named non-member or a repair while the hub is known to be offline is
exempt. A move already admitted can still finish; `hub.leave` is unchanged.

With `hub-admit-member/v1`, a caller moving the hub within the fleet can send
`target_must_be_member: true`. A missing `target_machine_id` refuses
`invalid_params`; explicit `null` refuses `target_not_joined` without a computer
in `detail`. A named target must be an active member in the applied log, or this
computer when sharing is disabled. For a nonmember, admission takes no hold
and refuses `target_not_joined` with `detail: {machine_id, name}` (`name` is null
if unknown): “‹Sandbank› hasn't joined your shared list yet. Join it from that
computer first.” If the name is unknown, the sentence starts with “That computer”.
When targeting this computer with sharing on, the refusal instead says “This
computer hasn't joined your shared list yet. Join it first.”
The request key also binds this flag; omitted and `false` are equivalent and
keep the legacy cross-fleet behavior. A joining caller should omit the flag.

Persistent holds and abort or commit receipts survive a restart. Use a
32-lowercase-hex request key for persistent holds and a 64-lowercase-hex hub ID
in `hub.move_committed`. A bound committed hold releases when the matching hub is
installed or its pending join takes over the fence. An unrelated hub or an
unknown target does not release it. A new admission or leave preparation may
supersede an earlier committed hold, but does not replace it until the new
switch commits or the leave finalizes. Aborting the newer request preserves the
earlier hold.

`hub-leave/v1` is available only to local Callosum, not Direct, paired devices, or
flow-scoped routes. The applied membership must contain only this computer;
otherwise preview or preparation returns `hub_has_other_members`. The join must
still be at checkpoint 0 or awaiting confirmation. The opaque `join_id` binds
the selected hub generation and the exact preview, including whether the fleet
is known. A changed join returns `join_report_changed`. Request keys, fleet IDs,
join IDs, and reservation IDs are 32 lowercase hexadecimal digits, and hub IDs
are 64. Returning to the
original hub does not import projects or Fonsos from the selected fleet.

With `hub-own-lists/v1`, Connected Devices can set `own_lists: true` on
`hub.admit_move` when the target is this computer and `target_must_be_member`
is not set. This always takes a persistent hold, even if the old log could not
be copied. The key binds the target, `own_lists`, and the optional `join_id`.
Open Fonso moves, permission recovery, conflict repair and a computer that is
resting after removal still prevent admission.

For an unfinished join, `hub.leave_preview {own_lists: true}` uses the same
binding even when the installed fleet has other members. Admission must carry
the returned `join_id`; a different or already applied join cannot be detached
this way. With no `join_id`, admission requires that no join is open.

For an own start, `hub.move_committed` accepts the current pin or `null` but
does not release the hold when that pin is observed. It remains until this
computer publishes its new first snapshot. `hub.cancel_move` can release it
before renewal starts or after a definite renewal refusal, but not while the
result of a renewal request is still unknown. The Message Bus and Credential
Vault capabilities are checked at run time; an older service leaves the
stored operation waiting for an update.

`hub.members` reports the latest verified key available for each machine's
`writer_episode`. The episode starts at zero and increases each time the log
records a readmission after removal. A removed machine keeps the episode it
was removed from.
`on_roster` is true only when that exact key is on the loaded Callosum roster or
matches this computer's own loaded key. A false value does not mean the member
was removed; use `removed` to check for a signed removal. A member this computer
knows only through another computer's vouch is not listed. When a removal only
certifies a list of keys, `key.history` is present but `pub` and `version` are
omitted. Removals do not supply a timestamp. `verified_through` is the applied
identity-log position covered by the cached membership proof. If the hub or
roster is not ready, the reply is `stale: true` and may still contain cached
members. With sharing disabled or without an installed hub, the reply has an
empty member list, no hub ID or log position, and `stale: false`.
See the [served replies](../test-vectors/hub-members-v1/).

Show every `hub.join_report` summary line before asking for confirmation. The
first line is the confirmation question. The join uses the other group's
install set and does not bring over packages from this computer. The report
always includes `dropped_packages: [{name, version, title?, used_by}]`, ordered
by package name. It lists packages selected on this computer that aren't
installed at any version in the other group, not packages installed only as
dependencies. `title` comes from the same verified release as in
`catalog.installed` and is omitted when unavailable. `used_by` lists the
sorted names of Fonsos that are still live after the join and come from this
computer, using their new names if renamed. Packages without such users have
an empty `used_by`. `dropped_pins: [{agent_id, packages}]` lists those Fonsos
by ID, with each one's lost `@scope/name@version` selections ordered by name.

A project entry has `pack_dropped: "@scope/name@version"` only if the join
discards its chosen memory pack: a new project arrives without the old
choice, and a matched project takes the other group's choice. The summary
lists those changes and up to ten lost packages, with a count of the rest.
The structured report lists every loss. The digest includes the structured
loss fields; apply refuses `join_report_changed` if the losses change after
the review.

Join report refusals include `no_join_pending`, `join_keys_pending`, `hub_unavailable`,
`pending_writes` (`detail.count`; return to the old hub to settle those writes), and
`join_member_removed` (this computer was removed from the selected fleet; readmit it first).
`pending_writes` counts every write to the previous hub without an outcome (identity-log
entries, residence, role preference and move records) and every open move, archive or
restore. When no verified residence is available, a join uses the latest completed
local move, then the maker recorded in the verified log. For a Fonso in the initial
snapshot, a chat registered here and not held elsewhere places the Fonso here;
otherwise the snapshot writer stands in for the maker. The carried `agents` and
`staying` entries include `place_from: "move" | "maker" | "chats"` only for these
conclusions, and the digest covers it. `agent.where` still uses verified residence
only. If the join cannot establish a place, it refuses `join_residence_unknown`
with `detail.fonsos: [{agent_id, name}]`.

A review also refuses `join_agent_retired_in_fleet` when a returning Fonso is retired or merged in the selected
fleet but live here, and `join_agent_conflict` when a returning Fonso has a different
role there, or a carried Fonso's merge target is neither carried nor in that fleet.
It refuses `join_archived_agents_present` while a live Fonso is archived by this
computer, and `join_agent_archived_in_fleet` while a Fonso it would claim is archived in
the selected fleet; the message names the Fonsos to restore first. Apply repeats both
checks before and after Verify it's you, and a join still at checkpoint 0 repeats the first.
Apply additionally refuses `join_report_changed` (the report or saved target really
changed), `operator_declined`, or `operator_presence_unavailable`. Declining leaves the
old registry intact and drops the selected fleet's held keys. A
`join_keys_pending` caller can retry every two seconds for up to a minute; a
computer already in the selected fleet must be awake and connected to serve keys.

Cancel refuses with `no_join_pending` when there is no confirmed join to withdraw,
or `join_not_cancellable` when key adoption or another change has already begun.
It also refuses with `operator_declined` or `operator_presence_unavailable` if
Verify it's you is not approved, and `invalid_params` for an unknown request
member.
See [hub join samples](../test-vectors/hub-join-v1/README.md).

While applying, each saved record is first applied and rolled back against the
caught-up registry. A name taken since the review is renamed with the review's
rule (`-{computer}`, the computer part shortened to fit, then `-2`, `-3`, ...) and
reported in `id_changes`; any other refusal stops the join with
`join_record_refused` rather than publishing a record every member would refuse.
A residence claim for a returning Fonso follows the fleet's existing record with
the next generation; `join_agent_held_in_fleet` stops the join if another current
member of that fleet holds it, and `join_agent_archived_in_fleet` stops it if the
Fonso was archived there after the last check, leaving the archive record as it is.
Before adopting the selected fleet, apply checks
that the vault holds keys through the epoch that fleet has committed now, and
fetches any missing ones. The fleet can still commit a new epoch after adoption,
while apply replays its log: when the replay meets a record sealed with an epoch
the vault lacks, it runs the same verified fetch again, importing into the
now-current fleet, and then continues. A join resumed in a new process at that
point does the same.

While a cross-fleet join is pending, and while apply replays the selected fleet's
log, the only hub write the joining computer may make is its own signed key
request. It verifies wraps against the selected fleet's membership log and waits
for every retained key through the epoch in the fleet's signed epoch register.

The join keeps the selected fleet's keys in the vault's held scope until apply
makes that fleet current, then drops the old fleet. On every hub reconnect the
computer names its vault's current fleet after the hub log's first entry; a
failed naming is logged and never stops the hub log. Vault answers become these
join codes:

| Vault answer | Join code | Effect |
|---|---|---|
| `fleet_not_held`, `fleet_epoch_unavailable`, `fleet_epoch_pending`, `fleet_unnamed` | `join_keys_pending` | Waits for keys. On `fleet_unnamed`, entorhinal names the vault's current fleet (`fleet.name_current`) and retries the adopt or import once. A join resumed in a new process uses the old fleet id saved in its plan as that name. |
| `unknown_method`, or `invalid_params` for the `fleet` selector (a vault from before fleet scopes) | `join_keys_pending` | Waits; the vault must be updated. Such a computer never starts the join. Dropping a fleet on such a vault has nothing to release and succeeds. |
| `store_error`, `fleet_peer_keys_unavailable`, another transient refusal, or the vault route unavailable or warming | `vault_unavailable` | Waits; retry. |
| `fleet_name_conflict` | `fleet_name_conflict` | Stops. The vault believes this computer is in a different fleet: a person must check. Until a later naming succeeds, every new report and apply refuses with it. |
| `fleet_members_mismatch` | `fleet_members_mismatch` | Stops: this computer is not among the selected fleet's key holders. |
| `fleet_is_current` | `fleet_is_current` | Stops: the fleet to drop is still current. |
| `fleet_wrap_refused`, `fleet_epoch_capacity`, `fleet_epoch_open_failed`, `fleet_epoch_not_pending` | The vault's code | Stops. |
| Another permanent refusal, such as `not_found` or `corrupt` | The vault's code | Refused; the background resume keeps retrying. |

A join that stops is not retried in the background; the next `hub.join_apply`
tries again. Besides the vault codes above, the background resume stops on
`join_report_changed`, `invalid_params` (the saved plan cannot be read),
`join_hub_replaced` (the bus now serves a different hub), `join_record_refused`,
`join_agent_name_unavailable`, `join_agent_held_in_fleet`,
`join_archived_agents_present` and `join_agent_archived_in_fleet`. A join still at
checkpoint 0 can instead be withdrawn with `hub.join_cancel`.

The `entorhinal/hub-move` peer share exposes only `hub.move_status` to paired
computers. Callosum carries a paired computer's call on a `reserved:callosum`
route with a daemon-stamped federated `computer` scope. The bind harness does
not identify the caller.
Such a route may call only `hub.move_status`; it cannot admit or cancel a move or call
any other operation. Callosum's local routes and the phone and desktop app routes keep
their usual admission.

The hold also clears when a different hub is installed or after 30 minutes.
New Fonso moves refuse `hub_moving` during the hold, while the bus reports a
move, or when a different hub is being installed. While seeding, reads keep
serving and shared writes refuse `hub_not_ready` with the message "hub is moving".

## Sessions, claims and roles

Claims say which of the operator's machines holds a Fonso or a role, or
which archive holds a Fonso. The hub's `KV_residence` watch maintains the
local view; reads never wait on the hub. Callers must not treat a stale claim
as authority to act. Without a
selected hub, Fonso whereabouts report `unclaimed` at epoch 0: known on a
local store with sharing disabled, otherwise unknown and stale. Role reads
without a selected hub report an unobserved role: epoch 0, no holder or
source, unknown and stale. The fence version is 0. Local role leases still
work with sharing disabled.

`agent.register_session` accepts optional `role: "head" | "delegated"`.
Omission stores `head`, including for existing bindings; any other value
(including null or a non-string) refuses `invalid_request` before writing.
Re-registration, reference re-keying and host-kind changes update the session
role in place while preserving the existing network history. This field is
independent of `registered_by`, which records the admitting capability.
Registration replies and binding rows in `agent.sessions`, `agent.sessions_watch`,
`agent.session_for_ref`, `agent.session_for_runner` and `agent.session_for_harness`
include `role` only for `delegated`; head replies omit it, preserving existing
bytes. Head sessions move with the Fonso. Delegated sessions and their records
stay on the computer that launched them and do not block a move.

| Operation | Kind | Who | What it does |
|---|---|---|---|
| `agent.register_session` | mutate | orchestrator or host | Bind a Fonso's session reference to its host session. Optional `project_root` is a 1–4096-byte string when sent (not null); omission keeps a stored root, or stores unknown for a new binding. Unknown roots read as null in `agent.session_for_ref`, `agent.sessions` and `agent.session_for_runner`. Required `runner` names the llm-runner module hosting it (1–64 bytes, no control characters); omission, null or an empty value refuses `invalid_request` before writing. Re-registration records the named runner, and any re-registration clears the end time. A runner and session id already bound to another binding refuse `session_bound_elsewhere`. Optional `network` (`yes`, `no` or `unknown`; `null` is absent, anything else refuses `invalid_request`) is appended to the binding's network history when it differs from the current value, stamped at commit; a full history refuses `network_history_full` and registers nothing. The reply never echoes `runner` or `network`. |
| `agent.set_session_network {harness, session, network}` | mutate | orchestrator only | Record whether the Fonso behind a host session's binding can reach the network: `yes`, `no` or `unknown`. Replies `{network, since_ms}`. The current value again writes nothing and replies the current entry's `since_ms`. `since_ms` is the module's clock when the entry commits, raised to one past the previous entry's if the clock is not past it, so each binding's history is strictly increasing. An unknown session refuses `not_found`; a value outside the three `invalid_request`; a binding already holding 1,024 entries `network_history_full`, with nothing written. |
| `agent.set_data_refs {agent_id, refs}` | mutate | orchestrator only | Replace the Fonso's data references with exactly `refs`, each `{ref_kind, ref}`; `[]` clears them. A data reference names a piece of the Fonso's data that no session runs. Replies `{agent_id, count, changed}`; the same set in any order answers `changed: false` and writes nothing. At most 256 refs, `ref_kind` 1 to 64 bytes, `ref` 1 to 512 bytes, no duplicates, none of the kinds `agent`, `package-closure` and `session-bindings`, and none that a live session of the Fonso holds (`invalid_params`). Only the computer that holds the Fonso takes it: elsewhere, or while it is archived, `agent_held_elsewhere` with `detail: {agent_id, status, epoch, holder?, holder_name?}`. `hub_not_ready` while the holder isn't known yet; retry. `move_in_progress` with `detail: {cut_id, side, step, kind?}` while a move, archive or restore is open. Also `unknown_agent` and `gone`. A computer that shares nothing accepts it for its own Fonsos. Declared by the manifest capability `agent-data-refs/v1`. See [data references](agent-move-contract.md#111-data-references) and the [samples](../test-vectors/agent-data-refs-v1/README.md). |
| `agent.end_session {harness, session, runner?, if_runnerless?}` | mutate | orchestrator only | Mark the binding of a host session ended at the module's clock. Replies `{found: true, ended_at_ms}`, the first end time again on a repeat (nothing written), or `{found: false}` for an unknown session. A runner different from the recorded one refuses `runner_mismatch`. With `if_runnerless: true`, only a binding with no recorded runner ends: a recorded runner refuses `runner_present` with `detail: {runner}`, and naming a runner as well refuses `invalid_params`; both write nothing. An already-ended binding still repeats its first end time, and an unknown session still answers `{found: false}`. |
| `agent.sessions {agent_id, cursor?, limit?, open?}` | query | any | One Fonso's session bindings, newest registration first, ties by `(ref_kind, ref)`: `{sessions: [{runner, session, harness, ref_kind, ref, project_root, registered_at_ms, ended_at_ms, liveness, network}], next_cursor}`. `limit` defaults to 100, at most 500; `next_cursor` is opaque and null on the last page. `liveness` is `active`, `gone` or `unknown` as `agent.session_liveness` answers it, and `gone` when the mirror cannot vouch for a session whose binding has ended. `network` is the binding's current network value, `unknown` with no history. A retired Fonso still lists; an unknown id refuses `unknown_agent`. |
| `agent.retired_chats {cursor?, limit?}` | query | `reserved:magic-context` only (`caller_forbidden` otherwise, `Direct` included) | This computer's chats of Fonsos retired with reason `deleted`, directly or at the end of a merge chain: `{chats: [{retired_agent_id, agent_id, opened_here, harness, session, ref_kind, ref, role?, also_held_by: [{agent_id, harness}]}], next_cursor, caught_up, incarnation}`. Bindings carried in by a move and never opened here are listed with `opened_here: false` and null `harness` and `session`. `also_held_by` names other bindings holding the same session id under another harness whose Fonso is outside the chat's retired chain. Ordered and keyset-paged by `(retired_agent_id, ref_kind, ref)`; `limit` as `agent.sessions`. `caught_up` is true when the hub log tail has applied up to the hub head it read at its last connection, and always true off a hub. Samples and reader rules: `test-vectors/agent-retired-chats-v1/`. |
| `agent.sessions_watch {agent_id, open?}` | watch | any | Session binding changes for one Fonso, with the same rows and ordering as `agent.sessions`. Opens with `{kind:"resync", sessions:[...]}` when all rows fit its default page; otherwise `{kind:"resync", truncated:true}` tells the client to read `agent.sessions`. Subsequent `{kind:"changes", sessions:[...], removed:[{harness,session}]}` notices report committed registrations, rekeys, runner/harness changes, ends, reopenings, network changes, move imports and pruning. `open:true` excludes ended bindings and reports an end as removed. Unknown fields refuse `invalid_request`; unknown Fonsos refuse `unknown_agent`. Buffer lag or an oversized notice forces resync rather than losing changes. Legacy bindings without host keys appear only in resyncs. Shares the 16-watch cap, 192 KiB notice limit and 200 ms quiet / 1 s ceiling debounce; ends on cancellation or drain. |
| `agent.current_sessions {cursor?, limit?}` | query | any | The current chats on this computer, one per eligible Fonso, in `agent_id` order. Replies `{sessions, next_cursor, revision, incarnation}`. Default `limit` is 100; allowed range 1–200. Continue with the opaque `next_cursor`, null on the last page. `invalid_cursor` means restart from the first page. |
| `agent.current_sessions_watch {}` | watch | any | Opens with a cursor-only `{kind:"resync", cursor:{incarnation, seq}}`, then sends the same shape when current chats may have changed. Re-read `agent.current_sessions` from the first page; `seq` is local to the stream, not the list revision. Reconnect with `{}`. Uses the shared per-route and global limits and 200 ms quiet / 1 s ceiling debounce. |
| `agent.session_for_runner {runner, session}` | query | any | The Fonso, harness, reference, project root and end time bound to a runner's session id, with `network` (the current value, `unknown` with no history) and `network_history: [{network, since_ms}]`, oldest first and empty with no history. Sessions registered without a runner are `not_found` here; look those up with `agent.session_for_harness {harness, session}`. |
| `agent.session_residence {runner, session}` | query | any | Whether this machine holds a session's Fonso, from one local read snapshot of its binding, open move, cached claim and self identity. Replies `{state, agent_id?, held_on?, holder?, holder_name?, epoch?, cut_id?, read_at_ms?}` with absent fields omitted, never null. Unknown fields, an empty or over-64-byte runner, control characters in the runner, or an empty or over-256-byte session refuse `invalid_request`. |
| `agent.session_for_harness {harness, session}` | query | any | Resolve a host session regardless of its runner, with exactly the same reply as `agent.session_for_runner`: `agent_id`, `runner` (null when unrecorded), `session`, `harness`, `ref_kind`, `ref`, `project_root`, `ended_at_ms`, `network`, `network_history` and `incarnation`, plus `heldOn` when data is on another machine. Requires a 1–32-byte harness and 1–256-byte session; unknown fields or malformed requests refuse `invalid_request`, and unknown sessions refuse `not_found`. |
| `agent.for_session` | query | any | The Fonso and reference bound to a host session. |
| `agent.session_for_ref` | query | any | The Fonso, host session and project root bound to a reference, with `runner` (the bare module id of the llm-runner hosting the session) only when the binding has one recorded; a binding without one omits the key rather than sending `null`. Re-registration must name a runner, including when the existing binding has none recorded. |
| `agent.session_liveness` | query | any | `active`, `gone` or `unknown` for up to 256 references, in order, from the trusted `prefrontal.session-liveness` bus mirror; `unknown` while the watch is unavailable or unreconciled. See [session-liveness-contract.md](session-liveness-contract.md). |
| `agent.where` | query | any | Which machine or archive holds a Fonso, from the cached claim, plus any blocked move's participant and ref explanation. A `held_here` result includes `waiting_modules: [{module, since_ms, reason, detail?}]`, sorted by `module` and omitted when empty. Reasons are `not_installed`, `format_unreadable` (installed, but cannot read the stored format), and `import_failed` (with the participant's refusal as `detail: {code, message?}`). Only `import_failed` includes `detail`. An archived result can include the signed writer's box ID (`archived_on`) and member name (`archived_on_name`, null if unknown). |
| `agent.where_many` | query | any | The same location fields as `agent.where` for 1–64 Fonso ids in request order; unknown Fonsos are omitted. |
| `computer.rest_status {}` | query | any | `{"rest":null}` or `{"rest":{"reason":"removed_from_account","at_ms":N,"fonsos":N}}`. Counts living Fonsos that are resting here. Returns no rest when another computer has taken over. |
| `computer.state_watch {}` | watch | Unscoped Direct and unclaimed paired desktops; no flow routes | Opens with `{"kind":"changed","changed":["reconcile","rest"],"cursor":{"incarnation":"…","seq":0}}`. Later notices include only the changed names, in that order. Re-read `hub.reconcile_status` for `reconcile` and `computer.rest_status` for `rest`; the watch carries no state. It uses the same change tokens as `hub.reconcile` and `computer.rest` on the bus, but needs no bus and stays available while resting or the list is fenced. Changes can be coalesced (200 ms quiet time, at most 1 s); replay progress alone does not count. Reconnect with `{}`. |
| `computer.end_rest {at_ms, request_key}` | mutate | unscoped Direct only | Always asks for Verify it's you unless replaying the same successful key for the same removal. Returns `{"rest":null}`. Refuses `rest_changed` for another removal, `not_resting` once the computer is back or a rest is no longer active, and `request_key_reused` when the same key names a different removal. |
| `agent.waiting_for {agent_id}` | query | `reserved:<module>` only | Read this computer's committed waiting row for the calling module. Replies `{agent_id, waiting, since_ms?, cut_id?}`; both optional fields are present when `waiting` is true. No row, including for an unknown Fonso, returns `waiting: false`. Other callers get `caller_forbidden`. |
| `agents.ever_here {}` | query | Unscoped local `reserved:callosum` only | Returns `{ever: true}` if any Fonso has had its home on this computer, even if it is now retired, merged, archived, or moved away. Returns `{ever: false}` only when the local store rules out any such history. Unproven residence returns `residence_history_unknown`; an unavailable, damaged, or foreign store also refuses. Requires neither an account nor a ready hub. Other callers get `caller_forbidden`. |
| `node.self {}` | query | any | This machine's identity-log identity: `{author: string or null, display_name: string or null, box_id?: string, sharing: "disabled" or "enabling" or "enabled"}` inside the usual `{result: ...}` envelope. Unknown params refuse `invalid_request`. |
| `agent.fleet_identity_watch` | watch | any | Stream of changes to `agent.fleet_identity`. Opens with `{token?}` and sends `resync` or `changes` notices; on `resync`, read `agent.fleet_identity` once. |
| `agent.where_watch` | watch | any | Stream of whereabouts invalidations. Opens with `{agentIds?, cursor?}` and sends cursor-only `resync` notices; on `resync`, read `agent.where_many` once for the location rows. |
| `catalog.installed {}` | query | any | The fleet install lock plus packages still applied by this computer's active or degraded generation, sorted by name, version and kind. Each row gives `pinned` (in the fleet lock), `here` (`active`, `waiting`, `skipped`, or `unknown`), and `waiting_for` (on `waiting` rows only: sorted module IDs that still owe an acknowledgement). A `skipped` row has the same `reason`, `module?` and `tokens?` as in `catalog.install_status`. An `active` row that isn't `pinned` has `held_for` (the missing capability tokens) if this computer keeps the release because of them; without it, the release is being removed here, or a change to the install set is still being prepared. Pinned rows include `selected: true` for explicit roots and `required_by` when there are direct parents in the graph of a locally held, exactly matching generation. `approval_here: "needed"` appears on a selected third-party catalog release without local approval of its exact version and digests. An installed catalog package, including a dependency, can have `update: {version, approval_here?}` for the newest verified release the current lock can take. A dependency offer fits all current dependents' ranges without moving a selected root. The nested approval marker applies to that exact newer release. Absent `update` does not mean up to date. `used_by: {agents, projects, computer}` lists sorted IDs per package name, not per version. Catalog rows have `publisher: {scope, first_party?}`; treat absent `first_party` as not first-party. GitHub skill rows have source fields instead of `publisher`. A memory-profile row has `memory_profile: {role, serves, default_for, summary?}` when the exact manifest verifies locally: `role` is `project`, `agent` or `base`, `serves` and `default_for` list domains in manifest order (`[]` for none), and `summary` is the manifest's summary, when present. An absent `memory_profile` means unknown. This query and `catalog.used_by {package}` read the local store without waiting for the hub. Both include top-level `uses_behind: true` only when this computer shares its list and the connection is down or the local copy has not caught up. Its absence does not mean every computer has reported its uses. See [local readiness and available updates](catalog.md#computer-install-generations-and-acknowledgement). |
| `catalog.installed_watch {}` | watch | any; the local app, a paired desktop (`app`), a paired phone (`phone`), and a paired simulator (`simulator`), the same audience as `catalog.installed` | Sends an initial `{kind: "resync", cursor: {incarnation, seq}}`, then cursor-only notices of the same shape when the install marker or inventory changes, including when `uses_behind` appears or clears or when `used_by`, `approval_here`, `selected`, `required_by`, `update` or the top-level `updates` status changes. Re-read `catalog.installed` after each notice. The cursor is scoped to the open stream; reconnect with `{}`. Uses the shared per-route and global watch limits. |
| `catalog.check_updates {}` | query | Local Direct (including trusted local Desktop) or paired Desktop or phone without a Fonso or flow claim | Starts the hourly poll's update discovery without checking statuses or defaults, and returns immediately: `{state: "started"}`, `{state: "running", started_at_ms}`, or `{state: "recent", checked_at_ms}`. Checks never overlap and share a ten-minute floor after completion. Read the latest finished check as `updates: {checked_at_ms, complete, failed?}` in `catalog.installed`, absent before the first finished check. Failure entries are `{registry, reason}` with a registry URL and `unreachable`, `invalid`, or `bounded`, or `{scope, reason: "not_mapped"}` if the scope has no registry. Show "Up to date" only when `complete` is true and the row has no `update`. No confirmation. |
| `catalog.remove_from_all_preview {package}` | query | Direct; the preview also admits reserved routes | Returns a removal plan `{uses, project_resets, leaving, plan_digest}` for an installed root. On a computer that shares its list, the preview checks that the hub log is ready and gives catch-up up to eight seconds before planning. It refuses with the same hub errors as removal, including `hub_unavailable` if it cannot catch up and `hub_not_ready` while the hub is moving or joining. Refuses `not_a_root` for a non-root, `package_required` with `detail.required_by` when surviving roots require the package, and `package_in_use` with `detail.users` while the leaving packages are in use. |
| `catalog.remove_from_all {package, plan_digest, request_key}` | mutate | Direct, with computer confirmation | Removes a root from the fleet install set after the computer confirms the previewed plan. Refuses `operator_approval_stale` if the plan changed. Removal is a replacement generation; consumers remove their old work and acknowledge even when the new closure is empty. |
| `catalog.agent_remove_preview {agent_id, package}` | retired | — | Use `catalog.remove_from_all_preview`. |
| `catalog.agent_remove {agent_id, package, digest, request_key}` | retired | — | Use `catalog.remove_from_all`. |
| `catalog.app_install` | retired | — | Use `catalog.install_target_set`. |
| `catalog.update_preview {package, version}` | query | Local Direct or paired phone without a Fonso or flow claim | Preview a verified installed root's update, including the file diff and package uses. Does not prompt or change the selection. |
| `catalog.review_prepare {change, review: "v2", replaces?, accepts?}` | query | Apps: unscoped local Direct (including the trusted desktop), or `reserved:callosum` with a daemon-stamped federated `app` or `phone` scope, without a Fonso or flow claim | Install review v2. `change` is `{add: {name, version?}}`, `{update: {name, version}}` (or `{name, commit, content_sha256}` for a GitHub skill), `{remove: {name}}`, or `{approve_here: {name, version}}`. Resolves, verifies and runs each consumer's `check` with `review: "compact/v2"`, then stores the review machine-locally and returns `{state: "review", review_id, review_digest, expires_at_ms, complete: true, change, requested_by?, subject, packages, sections, picks?, needs?, sources, update?}`. For `approve_here`, the release and dependencies are `present`, pending approvals are marked `approval_here: "needed"`, and `update`, `picks` and `needs` are absent. An unselected release or closure without pending approvals refuses `approval_not_needed` with `detail: {name, version}`. Never prompts and never writes the selection, a pin, a grant or a generation. `replaces` must name a current review of the same change: otherwise `review_replaced` (with `detail.review_id`) or `replace_mismatch`. See [catalog.md](catalog.md#install-review-v2). |
| `catalog.review_get {review_id, accepts?}` | query | Same as `catalog.review_prepare` | The stored review, in the same shape, including a proposal's review (`requested_by`). `review_unknown` if this computer did not prepare it. A review with a pick feature that `accepts` doesn't list (`picks.packages`, `picks.grant`) refuses `review_requires_newer_app` with `detail.feature`. Without `flow.growth_text` in `accepts`, the reply omits optional flow access growth text but keeps the stored review digest. |
| `catalog.review_picked_grants {review_id, review_digest, selections}` | query | Same as `catalog.review_prepare` | The permission records behind the ticked options, for the asking device to sign: `{review_id, review_digest, selections, selections_digest, signatureList, grants: [{section, grant_id, record_b64url, payload_b64url, card, signing: "check"}]}`. `grants` is empty if nothing ticked needs a permission. Writes nothing. Refuses `review_unknown`, `review_expired`, `review_replaced`, `review_changed` and `pick_invalid`. See [catalog.md](catalog.md#signed-permissions-in-a-review). |
| `catalog.review_source {review_id, source_ref, offset?, length?}` | query | Same as `catalog.review_prepare` | `{bytes, offset, total, sha256, language, expires_at_ms}`: a chunk (at most 1,048,576 bytes, standard base64) of exactly the script the review names, from its verified archive, re-hashed on every read. Refuses `review_unknown`, `review_expired`, `source_unknown` and `source_mismatch`. |
| `catalog.review_compare {review_id, package}` | query | Same as `catalog.review_prepare` | The `catalog.update_preview` file comparison, computed between the review's exact `from` and `to` archives for that package. `not_in_review` if the review does not update it. |
| `catalog.review_apply {request_key, review_id, review_digest, selections?, grant_containers?}` | mutate | Local Direct or paired Desktop; confirmation on the asking device | Applies install, update and removal reviews through the shared install write, and `approve_here` as below. Rechecks before and after the device check, and returns `{state: "applied", generation, pin_digest}`. No effect on `review_changed` (new review in `detail` when available), `review_expired`, `review_replaced`, `review_bound_to_proposal` or `pick_invalid`. `grant_containers: [{section, grant_id, container_b64url}]` carries the signed permissions behind the ticked options: anything but exactly those refuses `grant_containers_mismatch`, and signatures by a registered device can take the place of Verify it's you (see [catalog.md](catalog.md#signed-permissions-in-a-review)). `request_key` is bound to `(review_id, review_digest, selections, grant_containers)`: another binding refuses `request_key_conflict`; the same key replays the outcome. Paired phones get `use_review_apply_checked` for every stored review, or `review_unknown` if the review is no longer stored, without binding the request key. |
| `catalog.review_apply_checked {request_key, review_id, review_digest, selections?, grant_containers?}` | mutate | Same as `catalog.review_prepare`; asks for Verify it's you on the asking device for a new approval, unless that device already signed its permissions | The only phone apply operation. Applies install and update reviews like `catalog.review_apply`. For `approve_here`, records approval for the marked exact releases on the target without a shared or journal write and retries preparing that computer's generation. Removal reviews refuse `invalid_params` with `detail.field: "review_id"` before binding the request key; remove through `catalog.review_apply` on a computer. Same success, replay, and status as `catalog.review_apply`; refuses `review_unknown` if the review is no longer stored to verify its kind, even if status retains an attempt. |
| `catalog.review_status {request_key}` or `{review_id}` | query | Same as `catalog.review_prepare` | `{state: pending, applied, refused or unknown, generation?, code?}` for that one attempt (by review id, its latest attempt), kept 30 days. `unknown` means not seen here. |
| `catalog.auto_updates_set {on, expect_log_position, expect_fleet?, request_key}` | mutate | Same as `catalog.review_apply`; always asks for Verify it's you on the asking device, in both directions | Sets the shared switch and returns `{on, changed_at_ms, changed_on, log_position, fleet?}`. Use the `log_position` and `fleet` shown by `catalog.installed` (`0` if never set; omit `expect_fleet` on a standalone store). `setting_changed` returns the current setting in `detail`. Reuse the same key and arguments to replay the saved reply; changing any argument refuses `request_key_conflict`. A computer that isn't caught up refuses `hub_not_ready` without Verify it's you and never installs automatically. |
| `catalog.install_status {}` | query | Direct | Local package readiness: `{active, ready, pending_error?, default_install_errors?}`. Each generation summary has `generation_id`, `state`, and `skipped: [{name, version, reason}]`. Like `catalog.installed`, this reports `pending_error: {code, module_id?, package?}` when preparation fails. `module_id` identifies the module that reported the failure when known; `package` identifies the affected release as `name@version` when it is specific to one release. See [the recorded replies](../test-vectors/catalog-installed-v1/pending-error.json). |
| `catalog.trust_publisher` | retired | — | No longer served. The current install flow does not use or create publisher grants. |
| `catalog.hire_prepare {package, version?, project_id?, workspace_id?, request_key, agent_id?, review?, requested_by?}` | mutate | `reserved:prefrontal` | Check a persona and its closure for a not-yet-created Fonso. Send exactly one of `project_id` or `workspace_id` (else `invalid_request`). An unknown workspace refuses `not_found`. Returns the computer install review shape plus `agent_id`, without creating a Fonso or changing pins. Omit the id to draw one; an occupied id for a fresh request refuses `agent_id_taken`. An identical request replays the saved review. Both review formats bind the new Fonso's id and placement. With `review: "v2"`, send `requested_by: {agent_id}` to bind the review to the proposing Fonso. When Prefrontal relays the person's own hire, omit `requested_by` and the response omits it too. |
| `catalog.install_target_set {request_key, add: [{name, version?}], remove: [name], approve?: {review_digest, selections?}}` | mutate | Unscoped Direct or `reserved:callosum` with a daemon-stamped federated `phone` scope without a Fonso or flow claim; paired phones confirm on the phone | Changes the shared computer-wide selection. If newly added packages supply card facts, picks, or connection needs, first returns `{state: "review", review_id, review_digest, subject, publisher, sections, picks?, needs?, presence}` for the first addition, without Verify it's you or writing pins. Approve with the same edit and key. `review_changed` carries the updated review; `review_expired` requires a new key. Success returns `{generation, noop, pin_digest}`. Only project memory profiles may be added as memory profile roots; an ineligible root refuses `kind_not_allowed` with `detail.field`. Refuses `operator_approval_stale` if the confirmed selection, status or approval checks changed, and `peer_build_too_old` with `detail: {op, computers}` if a live hub computer does not advertise support. |
| `catalog.install_generation {}` | query | reserved catalog consumer | `{active, ready}` using the install closure entry shape, filtered to each explicitly declared `ck-catalog-consumer-<kind>/v1` capability. A generation may have an empty closure after filtering. Each active or ready generation can include `consumers`, the sorted, unfiltered list of module IDs whose acknowledgement it required. An empty list means no module had to acknowledge; if the field is absent, the generation was built by an older version and the list is unknown. Root entries carry `installed_by` and, when there is a card, `card_id`; dependency entries include `dependency_of` with root names. An approved computer review adds a generation-level `card_id` to reads and ack replies. Prefetch includes it only for consumers that supplied facts or picks for the review. The ID and selections are local to the approving computer and absent on another computer reconciling the shared target. A locally blocked preparation can also report `pending_error.code`. `catalog.install_generation` refuses `store_unavailable` while a hub join or hub enable is in progress, until initial hub catch-up reaches the hub head, or while an empty store is still discovering whether a hub is configured; consumers should retry then instead of treating missing packages as uninstalled. |
| `catalog.ack_activation {target: "install", generation}` | mutate | reserved catalog consumer | Returns `{generation}` filtered as above. The generation stays ready until every required consumer acknowledges, including previous consumers of packages that were removed. The agent-scoped form (with `agent_id` or `"target": "agent"`) is retired. |
| `catalog.status_watch` | watch | any | Pinned package status invalidations. Opens with `{token?}`; `changes` lists `{name, version}` identities whose state, blocking judgement or stale marker changed. `resync` requires rereading generation or context status. Tokens bind the process incarnation and local status generation. Shares the 16-watch cap and 192 KiB notice limit. |
| `agent.refresh_claims` | mutate | Direct | Compatibility operation. Refuses `identity_log_disabled` when sharing is not enabled and `hub_claims_watched` when the hub backend is selected. While enabled but waiting for selection, returns empty refresh counts. |
| `role.read` | query | any | The current role view from the selected hub record or local lease state. `held_elsewhere` is true only when the hub view is fresh and another computer in its current membership episode has an unexpired lease. It is always false for local reads and never true alongside `held_here`. |
| `role.fence` | query | any | Fence for curation; the version is the hub KV revision of `role.<name>` or, without a hub, the local generation. |
| `role.take` | mutate | Direct, after Verify it's you | Take a role or request handback on the hub. Setting the preferred machine while another current member holds the role replies `{epoch, held_here: false, handback_requested: true}`; a retry replays that outcome, not current possession. Without a selected hub, refuses `identity_log_disabled` if sharing is not enabled or `hub_not_ready` if it is. |
| `agent.take` | mutate | Direct, after Verify it's you | On a ready hub, take a Fonso whose holder can no longer serve it: a removed computer, a computer's earlier membership (it was removed and later paired again, so its old claims lapsed), or a legacy Engram author not mapped to a hub member (`engram:<author>`). It also claims Fonsos carried over from Engram that have no location record on the hub yet. Refuses `holder_is_member` for a current holder, `claim_pending` while the creator must write the first claim, `claim_integrity_failed` for a refused claim, `hub_not_ready` while the hub view catches up, and `caller_forbidden`, `operator_declined`, or `operator_presence_unavailable` when authorization or confirmation fails. |

When a computer is resting or has been replaced, creating or changing projects, workspaces, folders or Fonsos, granting folder approvals, and sending ordinary changes to other computers are refused; ending sessions, revoking permissions or approvals, withdrawing publisher trust or package status, recovery and verification, cancelling moves or archives, and ending a rest remain available.

`agent.where` and `agent.where_many` report a resting Fonso as `held_elsewhere` with `rests: "removed_from_account"`, `known: true`, `stale: false`, and null `holder`, `holder_box` and `holder_name`; its epoch stays the same, even at zero. An archived or moving Fonso, or one already on another computer, keeps its own answer. The optional `rests` member is absent otherwise; readers can treat any nonempty word there as a rest. `agent.session_residence` reports `state: "resting"` for a resting Fonso, and readers should ask again if they do not recognize a state. Watches keep their existing format and send an invalidation at the start and end. An operation refused because of rest returns `computer_removed` with `detail.at_ms` and a cause.

When a named release needs a capability no module here provides or declares,
`catalog.install_status` lists it in `skipped` with `reason: "capability_missing"`
and the missing `tokens`. If an older release is already active,
`catalog.installed` shows it as `here: "active"` alongside the named release
as `here: "skipped"`. A release held at the named version is just `active`.
`catalog.install_generation` sends consumers the held release as a normal
closure entry, without skip information. Its `locked` list includes known
holds with their active incarnations so consumers can keep their permissions.
See [the recorded replies](../test-vectors/catalog-capability-missing-v1/).

Each `agent.current_sessions` row is `{agent_id, harness, runner, session,
ref_kind, ref, project_root, registered_at_ms, ended_at_ms, liveness,
registration_revision}`. The session fields use `agent.sessions` encoding:
`runner`, `project_root` and `ended_at_ms` are null when unrecorded; liveness
is `active`, `gone` or `unknown`. A Fonso's current chat is its newest head
binding by registration revision, with the same tie-break as registration
itself. An ended head still counts. If that binding is held on another
computer or has no harness or host session, no older chat takes its place.
Delegated bindings, retired or merged Fonsos, Fonsos with an open move, and
archive or other-computer holders do not appear. Sharing off and known
epoch-zero `unclaimed` count as here. Stale but known residence can count;
unknown residence and integrity failures do not.

Pages with the same `(incarnation, revision)` come from the same list, except
for liveness. A changed list advances the revision and invalidates earlier
page cursors. The watch can send a notice without a revision change, but a
liveness-only update never sends one. Open the watch before reading the first
page to avoid missing a change. See the [served samples](../test-vectors/agent-current-sessions-v1/README.md).

For `catalog.review_prepare`, `update: {name, version}` accepts an exact
version of an installed catalog dependency without selecting it as a root.
An incompatible range refuses `pin_conflict` with `detail.requested_by`
naming the dependent; a name outside the install set refuses `not_a_root`.
The review lists the dependency as `status: "updated"` with `from_version`.
For a flow update, `accepts: ["flow.growth_text"]` opts into optional `text`
on `flow.update.access.growth[]`. Add `flow.template_text` for `text` on
`template_changed` entries, and add `flow.template_words` for their `words`
phrases. The template names work only in that order of prerequisites. Apply
rechecks use the original opt-in. `catalog.review_get` omits any wording the
reading app didn't opt into without changing the stored digest.

`accepts: ["package.changelog"]` on `catalog.review_prepare` opts into publisher
notes on added and updated `packages[].changelog` rows. The notes do not affect
`review_digest`. `catalog.review_get` only returns stored notes if that request
also opts in. `catalog.review_apply_checked` omits notes from replacement reviews.

Only unscoped local `Direct` can prepare or use `change: {update: [{name,
version}, ...]}`. The array contains 1–16 distinct installed catalog
packages, roots or dependencies, with exact versions; other names refuse
`not_a_root` with `detail.package`. Updated dependencies do not become roots. Paired desktops and phones refuse the array form with
`invalid_params` and `detail.field: "change.update"`. The review's `subject`
and `update.package` name the first package; its packages, sections, update rows
and use counts cover all changes. The same apply operation and request-key
replay apply to the whole batch, with at most one Verify it's you. Trusted local
Alfonso Desktop can skip it when every update is certified by CortexKit and
[adds no access](catalog.md#install-review-v2).

Install and hire reviews include `publisher.first_party: true` only for a
signing key certified by the pinned CortexKit root; otherwise it is absent.
A section is `{label, value, flow?}`. `value` remains the full consumer text;
`flow` can appear only for a flow subject when that consumer checked only the
subject's exact name and version and supplied structured data for it. Hires
review personas, so they don't show structured flow data. The review digest
binds both optional fields. See the [app review contract](catalog.md#installing-from-the-alfonso-app).

Install and hire reviews omit `needs` when empty; otherwise it is a list of
`{provider, resource?, consumer, connect_ref}` sorted by provider, consumer
module ID, then resource, with one row per provider and resource pair per
consumer. Only rows with a resource affect the review digest; the reference
does not.
Review calls to the consumer service use `catalog_consumer.check {plan_id,
packages, agent_id?, connect_ref?}`. The review reference is 32 lowercase hex
characters and is reused on approval rechecks and replacement reviews under the
same request key. Non-review checks and prefetch omit it. A check reply can
include `needs: [{provider, resource?}]`; see the
[consumer protocol](catalog.md#fonso-tools-and-consumer-protocol) for the
provider and resource validation rules.
A consumer declaring `ck-catalog-consumer-flow/v1` can also include
`flows: [{name, version, flow}]`; see the
[consumer protocol](catalog.md#fonso-tools-and-consumer-protocol) for the strict
flow shape and validation rules.

GitHub skills also use `catalog.install_target_set`: add or update with
`{name: "github:owner/repo#skill", commit, content_sha256}`. Both edits require a
review. Skill consumers receive GitHub pins in `catalog.install_generation` and
the consumer service without a publisher, manifest or archive digest. Inventory
rows include the source metadata, and a GitHub update preview refuses
`diff_unavailable`. See [GitHub skills in the install set](catalog.md#github-skills-in-the-install-set)
for the hash reply and peer capability gate.

`node.self` reads one local read-only snapshot without contacting the hub or
writing a journal entry. `author` is the opaque identity-log author compared with
`agent.where` and `agent.where_many`'s `holder`, or null until this machine has
learned its author. `display_name` is this author's own member name, as set by
`ck projects log name` (`member.set_name`): the same value another machine sees
as `holder_name`, or null when unset or when there is no author. `sharing` is the
local store's sharing mode, without the `identity_log.status` health overlay.
`box_id` is this computer's daemon
machine id (32 lowercase hex), present once HELLO_ACK provides it even when
sharing is disabled.

Hub holder ids are daemon box ids, not transport fingerprints. Use
the Callosum roster to map a box id to its current fingerprint. A migrated
holder without a known box is `engram:<author>` and must not be dialed or
looked up in the roster.
`agent.where` and each `agent.where_many` row include `holder_box` when the box
is known; `holder_name` remains the display name. A changed box mapping
invalidates `agent.where_watch` just like a changed member name. With the hub
backend selected, an observed claim for this computer's own box remains
`held_here` but stale while membership loads.

An archived Fonso is still a live identity, but no computer holds it. An
archived `agent.where` result and each archived `agent.where_many` row include
`agent_id`, `known: true`, `status: "archived"`, `archive_id` (32 lowercase hex),
`epoch` (the claim generation), and `stale`. The existing `cut_id` and
`read_at_ms` fields remain; `holder`, `holder_box`, and `holder_name` are
absent, not null. When the verified hub residence identifies its writer,
`archived_on` is that computer's box ID (32 lowercase hex), not the archive ID
or a label. `archived_on_name` is resolved the same way as `holder_name` and is
null when no name is known. If the writer cannot be determined, both fields
are omitted. Neither field appears on other locations. `agent.where_watch`
signals the change with its existing `{kind: "resync", cursor}` notice;
clients read `agent.where_many` for the row.

For a confirmed archive, session registration, Fonso tools and `agent.take`
refuse `agent_archived`; move admission refuses `not_holder`. Taking a Fonso
does not restore its archive.

Hub examples: [single location](../test-vectors/agent-sessions-v1/where-hub.json),
[batch locations](../test-vectors/agent-sessions-v1/where-many-hub.json), and
[fleet identity](../test-vectors/agent-identity-reads-v1/fleet-identity-hub.json).
See also [an archive with a named writer](../test-vectors/agent-sessions-v1/where-archived-cut.json),
[a batch with an archive](../test-vectors/agent-sessions-v1/where-many-archived.json),
and [the archive watch resync](../test-vectors/fleet-watch-v1/where-watch-archived.json).
Fleet identity identifies Fonsos, not holders; join it to the locations by
Fonso id. Plexus and Magic Context can pin the hub
[role read](../test-vectors/role-claims-v1/read-hub.json),
[handback reply](../test-vectors/role-claims-v1/handback-requested.json), and
[fence](../test-vectors/role-claims-v1/fence-hub.json) examples.
Without a selected hub, the [local examples](../test-vectors/role-claims-v1/local-read-fence.json)
show how `held_here` becomes false on release while the holder and generation
remain known. A role with no recorded generation has epoch zero and no holder.

On the hub, service modules hold a `role.lease {role}` watch to be candidates.
The holder renews every 20 s; act only within the confirmed monotonic window
in the notice (`issued_at_ms + valid_for_ms`), at most 45 s from the renewal's
send. Ack each notice via `role.lease.ack {role, seq}` within 5 s, and use
`role.lease.release {role, gen}` after stopping or `role.lease.yield {role, gen}`
after honoring a handback. These calls must use the route that opened the
watch. If no watch is registered for the role (for example, after a missed
ack), the call returns `lease_watch_closed`; open a new watch. If the watch is
still open on another route, the call returns `caller_forbidden`. An ack that
does not match a notice still awaiting acknowledgement returns `lease_ack_stale`.
Fence irreversible work by the lease `gen`; this is distinct from the
changing KV revision returned by `role.fence`. A reader must not infer a live
local lease from `role.read` or a successful `role.take`.
Once a member's removal is applied, the role lease held by that episode is void.
A candidate can acquire it without waiting for expiry or an operator take. A
computer that sees the replacement before the removal holds it until it applies
the removal or its own timer for the previous lease expires. A computer missing
only from the local roster does not count as removed. Operator takes remain
available; Fonso residence still requires a move or a forced take.

A module may open a `role.lease` watch, and ack, release or yield it, only for
roles it declares, on an unscoped route bound to its own reserved principal.
It declares them in its manifest's `role_declarations` under the capability
name `role-lease/v1`: `{"roles": [<pattern>, ...]}`, at most 64 patterns.
A pattern is an exact role name (the grammar above) or `<prefix>.*`, which
matches every role starting with `<prefix>.` but not `<prefix>` itself. Other
members of the object are ignored. A malformed declaration counts as no
declaration and is logged once at WARN naming the module. The daemon serves
the object unchanged in the module's `catalog.list` entry, and a module can
replace it while running with `catalog.update_role_declarations`.

- Only an entry marked `first_party` counts. A third-party module's
  declaration is ignored (logged once): it admits nothing and blocks no one.
- A role name that declarations of two modules both match, exactly or by
  prefix, is refused for both: `caller_forbidden` with
  `detail: {reason: "role_declaration_conflict", role, modules: [...]}`.
  A stopped or restarting module keeps the names it last declared, so
  another module can't claim them while it updates.
- Entorhinal reads `catalog.list` over its own daemon connection and reads
  it again after each catalog change. A refused `role.lease` gets one fresh
  read, up to 2 s, before the refusal is final; acks, releases and yields use
  the last good read and never wait.
- If a module's new declaration stops covering a role it holds a watch for,
  that watch ends (`StreamEnd`), as after a missed ack. Its lease lapses, so
  another computer's candidate can take the role. Its later calls for the
  role return `caller_forbidden`.
- Until it declares, `reserved:magic-context` keeps `dreamer.*`, and another
  module's declaration of those names is refused as a conflict. Once it
  declares anything under `role-lease/v1`, only its declaration counts. This
  fallback will be removed once Magic Context declares its roles.
  `connector_home` has no built-in owner: a module, including
  `reserved:plexus`, may lease it only by declaring it under `role-lease/v1`.

`role.read` and `ck roles` accept any valid role name, declared or not.
Samples: [catalog entries](../test-vectors/role-lease-declarations-v1/catalog.json),
[an admitted declared role](../test-vectors/role-lease-declarations-v1/admitted.json)
and [a third-party and two conflict refusals](../test-vectors/role-lease-declarations-v1/refusals.json).

`agent.session_residence` is intended for restoring a session from backup before
making it writable. Its precedence is:

1. No `(runner, session)` binding: only `{state: "not_registered"}` (no move evidence).
2. The binding has `held_on`: `elsewhere`, with `agent_id` and `held_on` exactly as
   stored. This is a store-origin machine ID, not an engram author. No name is
   given because there is no trustworthy join to the author-keyed `member_name`
   table. `holder`, `holder_name` and claim fields are omitted in this branch.
3. The Fonso has a local open move, using the same definition as `agent.where`:
   `moving`, with `agent_id`. Wait before restoring writability.
4. An unread claim when sharing is not disabled, an archived, stale or
   integrity-failed claim, or an epoch at least 1 without this machine's author
   identity: `unknown`. An [archived session's reply](../test-vectors/agent-sessions-v1/session-residence-archived.json)
   has no computer holder fields.
5. A usable claim at epoch at least 1: `here` when held by this machine's author,
   otherwise `elsewhere`.
6. Epoch 0 with no holder: `unclaimed`. An absent claim also means verified
   `unclaimed` at epoch 0 while sharing has never been enabled, just as in `agent.where`.

From the claim checks onward the reply includes `agent_id` and the available
claim fields. With no cache row and sharing on, no claim fields are invented.
Only `here`, or `unclaimed` at epoch 0, permits making the restored session
writable; `elsewhere` and `unknown` require read-only access. Residence is stricter
than `agent.where`: the latter retains its existing status even for stale claims,
refuses integrity-failed claims, and reports a positive-epoch claim without self
identity as `held_elsewhere`. Neither read contacts the hub. Served examples are in
[`agent-session-residence-v1`](../test-vectors/agent-session-residence-v1/README.md).

Registering a different `ref` for the same `(harness, session_id)`, `agent_id`
and `ref_kind` re-keys the existing binding in the registration transaction.
Its network history follows the new key, its `registered_by` stays unchanged,
and its end time is cleared because registration means the session is live.
The runner is kept unless one is supplied, and the registration time is updated.
An occupied destination reference refuses `ref_bound_elsewhere`, even if it
belongs to the same Fonso; another Fonso or reference kind on the host session
still refuses `session_bound_elsewhere` with the existing binding's detail.
Open moves and cached claims fence re-keys exactly as other registrations.
Re-registering the same reference for its Fonso may still move it to a different
host session and record the new caller role, as before.

The `agent-session-registration-revision/v1` capability advertises guarded
session registration. `agent.sessions {agent_id, include_revision: true}` adds
an integer `registration_revision` to each row. Omit the option or set it to
false to keep the previous reply; `agent.sessions_watch` is unchanged.

Pass the newest revision you know in `agent.register_session` as
`expected_registration_revision`. The check runs in the same transaction as the
write. A `head` registration is compared with the highest revision among all head
sessions of that Fonso, whatever their reference and ended ones included; `0`
means that the Fonso has none yet. So a caller whose database went back in time
can't put an older chat over a newer one. A `delegated` registration is compared
only with the binding of the requested `(ref_kind, ref)`; `0` means that there is
none. Bindings without an allocated revision read as `1`. Each successful
registration, also a repeated one, allocates a new highest revision and includes
it in the guarded reply. A mismatch refuses `registration_changed` with
`detail.current` set to the compared session-list row including its revision, or
`null`, and changes nothing.
Omitting the guard keeps unconditional registration and the previous reply.

`agent.sessions` accepts optional boolean `open`. True selects only bindings whose
`ended_at_ms` is null, not a liveness-state filter; omitted or false lists every
binding with unchanged reply and cursor bytes. Ordering and keyset pagination
are unchanged. Open-only cursors carry an `open:` tag; using a cursor with the
other filter refuses `invalid_request`. Migration 17 adds a partial ordered
index for open-only paging, avoiding scans of a Fonso's finished backlog.

A moved Fonso's finished sessions are listed on the new machine, marked as held on
the source machine (or an earlier data-holding machine), and cannot be opened there
until a backfill. The nullable `session_binding.held_on` column records that
machine's store-origin ID, not its claim author. `agent.sessions`,
`agent.session_for_runner`, `agent.session_for_harness` and `agent.session_for_ref` include `heldOn` only
when non-null; local rows and returning data use null and omit the key.
Registration and same-Fonso re-keying refuse held-elsewhere rows as
`session_on_other_machine`, detail `{machine_id}`, with nothing written.
Moves carry only live-at-admission sessions as participant refs, fixed even if
they end during the move; finished rows travel only as metadata and network
history. More than 256 live refs refuses `live_ref_cap` with `{live_refs, cap}`
before recording anything. See [session binding moves](agent-move-contract.md#11-session-bindings)
for stream versions, installation and collision behavior.

Session bindings are machine-local and never journaled. A binding is marked
ended by `agent.end_session` or an observed DEL for a previously decoded
session in the authoritative bus mirror, never from missing keys or an
unavailable watch. The mirror requires a live watch, a finished initial replay
and a valid `_reconciled` marker. A Fonso leaving this computer also ends its
head bindings: the source of a move ends the live head refs it carried when it
records `released` or `taken_over` (an archive's source when it records `done`), stamped with
that checkpoint's time, and a receiver's activation ends any other open head
binding of the Fonso that the move does not carry as live (see
[session binding moves](agent-move-contract.md#11-session-bindings)). Each such
end reaches `agent.sessions_watch` like any other. Delegated bindings that ended more than 365
days ago are pruned shortly after startup and hourly after that, unless the
Fonso has an open move. Head bindings (the default when no role is sent) and
bindings that never ended do not expire. Held-elsewhere rows follow the same
rule; pruning removes only metadata and history, never calls a participant,
and never deletes the data still held on another machine.

Each binding keeps a history of whether its Fonso could reach the network,
written by the orchestrator, which knows it from the session's plan. The
history is machine-local and never journaled like the binding, and it is
deleted with the binding, by retention or any other path. Entorhinal stores
the values without interpreting them, and an absent value reads `unknown`,
never `no`. Readers find the value in effect at a time from the last entry at
or before it.

The orchestrator writes in this order. It writes `no` before it removes the
Fonso's network, and removes the network only after that write has landed.
It writes `yes` only after network has been granted. Each entry is stamped
when it commits, so with this order any lag between the real change and its
entry errs toward `no`: an entry never says `yes` for a time the Fonso had no
network.

Both watches are declared with watch delivery in the manifest. A notice is
at most 192 KiB; a larger batch becomes one `resync`. One route may hold at most
16 watches open, of any kind, and at most 64 are open on the machine; a watch past
either limit is refused `watch_capacity` before it streams. A watch
ends when its caller cancels, its route closes or the module drains. Served
examples of every notice shape are in `test-vectors/fleet-watch-v1/`.

Role names are 1–64 bytes of lowercase letters, digits and underscores.
`role.take` carries a request id and the epoch it expects; a retry resends
the approved attempt without Verify it's you again. Other callers of
`agent.refresh_claims` and `role.take` get `caller_forbidden`.

Tests: `refresh_admission_empty_disabled_and_sync_seam_are_closed`,
`role_take_refuses_before_hub_selection_without_prompting_or_writing`,
`lease_handback_role_take_replays_preference_and_force_takes_removed_holder`.

## Moving Fonsos between machines

Rules are in [agent-move-contract.md](agent-move-contract.md); the guide is
[moves.md](moves.md).

A paired desktop or phone sends move requests to the computer holding the Fonso.
Its route binds as `reserved:callosum` with a daemon-stamped federated `app` or
`phone` scope. The caller's bind identity label alone grants no access. Of the
archive operations, only `agent.archive_targets` is advertised to paired phones.
Each new paired-device write needs confirmation on the asking device. The
prompt names the answering computer and the asking device. The trusted local
desktop exception does not apply. Flow-scoped writes stay refused.
`operator_declined` means no approval was given (with `detail: {reason: "backoff", retry_after_ms?}` nobody was asked, because the last
question was cancelled moments ago); `operator_presence_unavailable`
may carry a `detail.reason` when the daemon SDK exposes one. On a paired-desktop
route the holder names why its check could not run: `no_key` when the asking
desktop has no approval key on the holder (set up approvals with that computer
first), `not_connected` when it is offline, `withdrawn` when the check was
withdrawn, or `timeout` when it went unanswered.

| Operation | Kind | Who | What it does |
|---|---|---|---|
| `agent.move {agent_id, to, request_key}` | mutate | Direct, paired desktop or paired phone after Verify it's you; orchestrator; `reserved:engram` while lid-close moves are on | Start moving an idle Fonso to another computer. `to` is a member display name (`ck projects log name`) or the computer's 32-hex member id (`holder`). An unknown `to` refuses `unknown_member` with `detail: {to, known}` (every other member name, sorted) and a message like `no computer is named "<to>" here; known computers: … (names from ck projects log name)`. |
| `agent.move_status {cut_id}` | query | any, including paired phones | One move's local checkpoint, including any optional participant explanation for a diverged block and the Fonso's current local `waiting_modules` when nonempty, in the same shape as `agent.where`. |
| `agent.move_refs {cutId}` | query | any | Read `{cutId, agentId, refs: [{ref_kind, ref}]}` from the local move, archive, or unpacked restore cut's frozen plan, on source or receiver. Refs are the session refs and data references together, sorted, with synthetic `agent`, `package-closure` and `session-bindings` refs excluded. `cutId` is 32 lowercase hex characters; an unknown cut (or a restore cut before its sealed plan is unpacked) refuses `unknown_move`, and unknown request members refuse `invalid_request`. |
| `agent.moves` | query | any, including paired phones | Open moves, then the 32 most recently finished, with the same fields as `agent.move_status`, including `request_key` on source entries and `waiting_modules` when nonempty. |
| `agent.move_abort {cut_id, request_key}` | mutate | Direct, paired desktop or paired phone after Verify it's you; orchestrator | Cancel a move before its boundary. Only Direct can retry a stuck abort. |
| `agent.set_lid_close_moves {enabled, request_key}` | mutate | Direct after Verify it's you | Allow or deny engram's lid-close moves on this machine. |

## Archive and restore

Rules are in [agent-move-contract.md](agent-move-contract.md#12-archive-and-restore).

| Operation | Kind | Who | What it does |
|---|---|---|---|
| `agent.archive {agent_id, request_key, protection?}` | mutate | Direct or paired desktop after Verify it's you; orchestrator outside a flow | Start writing the local Fonso to an engram archive. Returns `{cut_id}`. A paired desktop supplying a password ticket gets `protection_not_remote`. Before freezing anything, a ticketless request gets `archive_protection_unavailable` if the holder requires a password; if engram cannot tell, retry `unavailable`. Older engram versions that do not serve the check still decide protection at seal time. |
| `agent.restore {agent_id, archive_id, request_key, protection?}` | mutate | Direct after Verify it's you; orchestrator outside a flow | Start restoring the Fonso's current archive on this computer. Returns `{cut_id}`. If the file carries waiting data and a fleet member doesn't list `agent.move.waiting`, the restore fails with `agent_data_waiting`, leaving the archive intact. Otherwise, a carried module that isn't running here or doesn't advertise `carried_import` remains waiting. |
| `agent.archive_targets {agent_id}` | query | any, including paired phones | Advise which current members can read the Fonso's live or archived ref kinds and formats, based on cached records. When known, `protection` is `account_keys` or `password_required` on this computer; it is omitted when engram cannot report it. While every member's node record lists `agent.move.waiting`, a member without a carried module (or a module a live Fonso's chats can do without) reports `waits_for_module {module}` without clearing `can_take`. While some member's record doesn't list it, `waits_for_module` for each carried module clears `can_take` on all targets, and a live Fonso with waiting rows also gets `archive_refused: {code: "agent_data_waiting", modules}` (sorted). This does not replace restore preflight. |
| `agent.archive_status {cut_id}`, `agent.restore_status {cut_id}` | query | any | Read `{cut_id, agent_id, state}` for a local cut of the named kind. A missing cut, move cut, or cut of the other kind refuses `unknown_cut`. |
| `agent.archives {}` | query | any non-paired caller or paired desktop | Read `{archives: [{cut_id, kind, agent_id, archive_id?, state, open, cancel_requested, created_at_ms, updated_at_ms}]}`. Open local archive and restore cuts come first, followed by the last 32 finished cuts. Ordinary moves are not included. |
| `agent.archive_watch {cut_id}`, `agent.restore_watch {cut_id}` | watch | any | Send the current status first, then changed snapshots, and end after `done` or `failed`. Fast transitions such as `cancelling` can be coalesced; a terminal status is still sent, even when the watch starts after the cut finished. |
| `agent.archive_cancel {cut_id, request_key}`, `agent.restore_cancel {cut_id, request_key}` | mutate | Direct or orchestrator outside a flow, without confirmation; paired desktop for archive cancel only, with confirmation | Return `{cut_id, state}`. Cancel before the residence swap starts or refuse `cancel_too_late`. An already cancelling or failed cut returns its current state, including when a competing residence write won the swap. A missing or wrong-kind cut refuses `unknown_cut`. `request_key` is required but replay uses the cut's state. |

Source `agent.move_status` and `agent.moves` entries, and the terminal
`agent.archive_status` and `agent.archive_watch` replies, include
`kept_chat_copy: {message}` when changed chats forced the source computer to
keep its own copy. The move is still `released` (or the archive `done`); the
message explains where the Fonso is and why the chats were kept. The field is
omitted otherwise. See [the move contract](agent-move-contract.md).

`agent.archive_targets` includes `open_archive` or `open_restore` when this
computer has an open cut of that kind for the Fonso. The object contains
`cut_id`, `state`, `created_at_ms`, and `updated_at_ms`. Neither key is present
when no local archive or restore is open for that Fonso.

When `move_in_progress` names a blocking archive or restore cut, `detail.kind`
is `archive` or `restore`. Ordinary move cuts do not include `detail.kind`.

`agent.archive` carries locally waiting module data when every fleet member
advertises `agent.move.waiting`; otherwise it refuses `agent_data_waiting`
with `detail: {modules}`. Cancelling an archive leaves its waiting data here.

## Shared identity log

Rules are in [hub-log-contract.md](hub-log-contract.md); the guide
is [sharing.md](sharing.md).

| Operation | Kind | Who | What it does |
|---|---|---|---|
| `identity_log.status` | query | any | Local log state, progress and pending writes, without contacting the hub. |
| `fleet.epoch_current {}` | query | any | Cached `{current?, highest_held?}`: the committed epoch named by the verified hub record and the highest committed epoch in this computer's vault. Pending mints do not count. Omit unknown members; reject unknown params with `invalid_request`. The read never contacts the hub or vault. Hold messages above `current` rather than dropping them: this computer's view can briefly lag another computer's rotation. |
| `identity_log.enable {without_agents?, only_if_empty?}` | mutate | Direct | Enable the shared log, or join it. Optional `only_if_empty` (bool, default `false`) lets unattended setup or upgrade retries enable only when no operator prompt would be needed: when the log is `disabled`, hub head is 0 and the local registry is non-empty (a project, workspace or Fonso exists), it refuses with `enable_needs_confirmation` before agent-import preconditions, prompting or changing the store ("local registry is not empty; run `ck projects log enable` to confirm"), regardless of `without_agents` or the agent-import marker (`agent.cutover`). An already enabled log, a saved enable plan, a hub head above 0, or an empty local registry behave as without `only_if_empty` (no prompt). |
| `member.set_name {display_name}` | mutate | Direct | Name this machine in the shared log. See [automatic names](#automatic-computer-names). |

Other callers get `write_not_permitted` (`identity_log.enable`) or
`caller_forbidden` (`member.set_name`).

When starting a new shared list requires Verify it's you, `identity_log.enable`
asks “Start the shared list of Fonsos and projects on this computer?” Both no hub
chosen and a chosen hub the computer cannot reach refuse `hub_unavailable`.
See the [served identity-log enable replies](../test-vectors/identity-log-enable-v1/).

A confirmed whole-store restore can start the list through the same saved
enable plan without sending `identity_log.enable` or asking for confirmation
again. It starts on an empty hub and only asks CortexKit to renew a non-empty
hub after verifying every entry was written by this computer. An unreadable
entry or one from another computer leaves the ordinary join rules in effect.

### Automatic computer names

While sharing is enabled, this computer also takes its member name from
Callosum. It reads `account_name` from `callosum.identity_read` shortly after
startup and then every 60 seconds, trims it, and ignores it unless it has 1 to
64 characters. The latest change wins:

- A name that differs from the last one seen from Callosum is published as this
  computer's member name, just as `member.set_name` would publish it.
- A name set with `member.set_name` stays until Callosum reports a different
  name from the one it reported at that moment. If Callosum doesn't answer within
  two seconds, the rename still goes ahead, but the name Callosum was last known
  to report is not updated.
- If Callosum has no name or can't be reached, nothing changes. If publishing
  fails, the next read tries again.

The name last seen from Callosum is kept only on this computer. It is never
shared, and adopting a store from another machine clears it.

## Errors

A refusal is an error envelope with a `code`, a `message` and sometimes a
`detail`. Codes common to every operation:

| Code | Meaning |
|---|---|
| `invalid_request` | The request does not decode, or a field is out of bounds. |
| `invalid_params` | A project operation's parameters do not decode. |
| `unknown_method` | No such operation. |
| `storage_unavailable` | The store is not open yet. |
| `store_unavailable` | The store could not be opened at startup, or `catalog.install_generation` refused because the install set is incomplete while joining or catching up to a hub. |
| `store_damaged` | SQLite reported damage or a file that is not a database. This refusal is not retryable and carries the `database_damaged` cause. |
| `legacy_sharing_unsupported` | The store still shares the old way and cannot open. See [the recovery instructions](sharing.md#when-something-is-wrong). |
| `storage_error` | A database error. |

Operation-specific codes are listed in the contracts.
