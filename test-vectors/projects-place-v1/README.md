# Projects & Workspaces and Fonso details v1

A Fonso is your long-lived AI partner.

These records come from entorhinal's real served `ProjectsHandler`, using
scratch stores. The desktop opens module
**`entorhinal`**, on the **management surface**, and sends
`{ "method": ..., "params": ... }`. Response files contain
records with a `case` label, the full `request`, the bound `principal`, and the
`reply`. Successful replies embed the handler's UTF-8 bytes, including the
`result` envelope. Refusals record the handler's error outcome as `code`,
`message`, and `detail` (`null` when the handler did not provide detail).

## List fields

`list.json` has one record per method from the same store. Studio has an
approved workspace folder and a workspace head. Atlas is in Studio and has
an approved project folder, a project head and one hiree, a domain, and a
memory-pack pin. Field Notes has no workspace, an unapproved project folder,
and neither a domain nor a pack. Its reads in [field-notes.json](field-notes.json)
return `result.domain: null` and `result.state: "unset"`, respectively.

| Screen field | Method | JSON path / interpretation |
| --- | --- | --- |
| Workspace ID and name | `enumerate` | `$.result.workspaces[*].workspaceId`, `.name` |
| Workspace folder and approval | `enumerate` | `$.result.workspaces[*].root`, `.approval.state`, `.approval.journalSeq`; a workspace without a folder has `root: null` and no `approval` |
| Project ID, name, and workspace | `enumerate` | `$.result.projects[*].projectId`, `.name`, `.workspaceId`; join to workspace ID, or list separately when `workspaceId` is absent |
| Project folders and approval | `enumerate` | `$.result.projects[*].roots[*]`; `$.result.projects[*].rootRecords[*].root`, `.approval.state`, `.approval.journalSeq` |
| Project without any folder | `enumerate` | `$.result.projects[*].rootless` is `true` only for a project registered without folders, not for one missing a local checkout |
| Search by name and folder | `enumerate` | Filter the returned `.name` and `.roots[*]` locally; the unfiltered call sends `{}` |
| Project domain | `context.project` | `$.result.domain`, with `$.result.project_id` identifying the project; the request uses `folder` |
| Project memory pack | `project.get_pack` | `$.result.state`, `.pack`, `.local`, `.status`; the request uses `project_id` |
| Pick a domain | `catalog.defaults` | `$.result.defaults[*].domain`; entries are sorted by domain |
| Default pack for a domain | `catalog.defaults` | `$.result.defaults[*].pack` on the entry with the selected `.domain` |
| Workspace head | `agent.fleet_identity` | `$.result.agents[*]` with `.role == "workspace_head"` and `.workspace.id` matching `workspaceId`; use `.agentId` and `.displayName` |
| Project head and hirees | `agent.fleet_identity` | `$.result.agents[*]` with `.project.id` matching `projectId`; show `.role == "head"` first, then `.role == "hiree"` in the same project, using `.agentId` and `.displayName` |

A hiree can only have its project's live head as supervisor. The supervisor
ID is not served in the app identity reads; the desktop groups by
`project.id` and orders by role rather than reading a separate supervisor
link. No watch is a notification that the `enumerate` list changed.
`agent.fleet_identity_watch` covers fleet identity, not the project and
workspace listing. Re-read `enumerate` to refresh that listing.

[`shared-repositories.json`](shared-repositories.json) shows `enumerate` with
three projects: Atlas has one local checkout and lists only its peer's
`octo/atlas-docs` repository; Field Notes has a local checkout and an empty
`sharedRepositories` list; Plexus lists `cortexkit/plexus` despite having no
local folders. When the peer removes its `octo/atlas-docs` checkout, Atlas's
`sharedRepositories` becomes empty without changing its local roots.

[`catalog-defaults.json`](catalog-defaults.json) shows `catalog.defaults {}`
both without a held statement and with a verified statement from the
`@cortexkit` registry. The query never fetches a list. No read browses packs
beyond the defaults; `project.get_pack` reports `.local` for the project's
actual pack, not for a defaults entry.

[`get-pack-unknown-project.json`](get-pack-unknown-project.json) calls
`project.get_pack` on a Direct route for an unknown project ID while another
project is registered. The handler refuses with `code: "project_unknown"`,
`message` set to the requested project ID, and `detail: null`, rather than
returning a `state: "unset"` pack result.

## Writes and admission

A plain local `Direct` bind is sufficient for the admitted operations below.
Entorhinal does not require a daemon application stamp. An admitted write may
still require a presence prompt before it can commit. The list reads and
`catalog.defaults` also admit non-Direct principals and do not prompt.
Paired callers confirm on the asking device. For paired folder approvals and
phone changes to domain or pack, the daemon must identify the route as coming
from Connected Devices (`reserved:callosum`) for a paired desktop or phone. The
route cannot act on behalf of a Fonso or flow. When a row notes a trusted
local Desktop exception, other Direct callers confirm on the computer that
serves the request.

| Desktop action | Method | Admitted caller and presence | Sample outcomes |
| --- | --- | --- | --- |
| Add a project from a folder | `register` | Direct or paired Alfonso Desktop; trusted local Desktop can skip the prompt | In a workspace and unplaced, including a plain folder that binds and is approved; root already owned by another project, repository already owned, conflicting workspace, missing folder, stale approval, unauthorized caller, and prompt outcomes below |
| New personal project | `register` with `roots: []` | Same admission as rooted registration, plus paired phone with confirmation on the phone | [Rootless project registration and head creation](rootless-projects.json); [shared fleet refusals](rootless-sharing.json); [registration with a kind and default pack](rootless-default-pack.json); [caller-chosen ID with idempotency, rename and rootless refusal](rootless-explicit-id.json); [phone creation and refusals](phone-creation.json) |
| Add a folder to the selected project | `add_root` | Direct or paired Alfonso Desktop; prompts after preflight except on trusted local Desktop | [Confirmed add, cancel, unavailable prompt, timeout, folder already registered to another project, missing folder, and stale approval](folder-writes.json) |
| Approve project folders or a workspace root on the target | `approve_root`, `approve_project`, `approve_projects`, `approve_workspace_root` | Direct or unclaimed paired Alfonso Desktop or phone; trusted local Desktop can skip the prompt | [Paired approvals, stale registration and file identity, unpaired refusal, and checking approval after a lost reply](paired-folder-approval.json) |
| Remove a folder from the selected project | `remove_root` | Direct or reserved executive without a prompt, or paired Alfonso Desktop with confirmation | [Remove the second or first listed folder, and refuse the last folder with sharing off](folder-writes.json); [remove the last local folder with sharing on](shared-folder-removal.json) |
| Create a workspace | `create_workspace`, or phone `register` with `workspace: {name}` to create its first project with it | Direct or paired Alfonso Desktop or phone for `create_workspace`; the combined operation is for a paired phone. Each asks for one confirmation on the asking device. | [Phone workspace and project creation](phone-creation.json); [older Desktop flow: register, then assign to a new workspace](create-workspace.json) |
| (note) | | | An unapproved folder's `folderApprovals[].reason` is display text and can include operating-system details. Do not match on it. |
| Rename a project | `register` | Same admission and confirmation as registration, even without roots | Send its existing `projectId` with the new `name` and omit `roots` and `workspaceId`. `result.roots` in this reply reflects the empty input; the existing folders and workspace are kept. A name already held by another project is accepted; stale approval is refused. |
| Approve one project folder | `approve_root` | Direct or unclaimed paired Alfonso Desktop or phone; trusted local Desktop can skip the prompt | Approves a bound folder; repeat is a no-op; unbound, replaced, stale, and unauthorized-caller refusals |
| Approve plain folders | `approve_root`, `approve_project`, `approve_projects` | Same admission and presence as Git folders | [Startup-bound plain folders approved one at a time, by project, and in a batch](plain-folder-approval.json); missing-folder refusals, and explicit rebind after removing Git metadata |
| Approve one project folder with expected epoch | `approve_root_confirmed` | Same admission as `approve_root`; confirmation cannot be skipped | [Confirmed approvals](approve-confirmed.json) |
| Approve workspace root with expected file ID and optional path | `approve_workspace_root_confirmed` | Same admission as `approve_workspace_root`; confirmation cannot be skipped | [Confirmed approvals](approve-confirmed.json) |
| Show the folder approval prompt | `approve_root_confirmed`, `approve_workspace_root_confirmed` | Paired Alfonso Desktop confirms on the asking device | [Exact prompts](paired-approval-prompts.json) for a unique computer name, a shared name with the shortest unique machine ID prefix, and an unnamed computer |
| Assign or move a project | `assign_workspace` | Direct confirms when moving the project's live Fonsos' name reservations to the destination workspace. Paired Alfonso Desktop confirms even without those reservations; the local reserved executive (`prefrontal`) does not prompt. Paired phones confirm moves into existing workspaces on the phone. | Assign and move; unknown project, conflicting Fonso name, stale approval, and an unrelated reserved principal refused. [Phone assignments and refusals](phone-assignment.json). |
| Review or move a project and end its reporting links | `project.move_preview`, then `assign_workspace` with `crossingLinks: "end"` and the preview's digest as `planDigest` | The preview is read-only. Where confirmation applies, the question names what ends as part of the move. | [Move previews, replies, refusals, and phone questions](project-move.json), including one, two, and four links. |
| Clear project placement | `assign_workspace` with `workspaceId: null` | Direct confirms when clearing an existing placement; paired Alfonso Desktop confirms. The local reserved executive may write without prompting. | `unassign`, `unassign-noop`, `assign-null` (live project Fonsos), `unassign-fleet-not-ready` |
| Set or clear a workspace folder | `set_workspace_root` | Direct confirms a set except on trusted local Desktop; Direct clears without a prompt. Paired Alfonso Desktop confirms both. | Set and clear (`root: null`); unauthorized caller, unknown workspace, relative/missing path, path naming a file, and stale approval |
| Change domain | `project.set_domain` | Direct with presence, paired phone with confirmation on the phone, or reserved executive without presence | [Set, change, clear (`domain: null`), unknown project, invalid domain, stale approval, and cancellation](domain-writes.json). A non-null domain must be a canonical catalog package name (`@scope/name`). |
| Change pack (set) | `project.set_pack` | Direct or paired phone; changes prompt, verified no-ops do not | Existing [confirmed set reply](../memory-pack-v1/set-pack-reply.json) and [pre-confirmation refusals](../memory-pack-v1/README.md). [Request-key refusals](pack-request-keys.json) cover changed arguments (`request_key_conflict`) and a key already used by another operation (`request_key_reused_across_ops`). |
| Change pack (clear) | `project.clear_pack` | Same admission and confirmation as `project.set_pack` | Existing [confirmed clear reply](../memory-pack-v1/clear-pack-reply.json). An already-unset pack is a no-op. |
| Rename a Fonso | `agent.rename` | Direct; trusted local Desktop can skip the prompt. The reserved executive does not prompt. | Confirmed rename; unknown or retired Fonso, workspace name taken, invalid name, stale approval, and unrelated reserved principal; prompt outcomes below |
| Retire a Fonso | `agent.dispose` | Direct with presence, or reserved executive without presence | Confirmed retirement. A new request for an already-retired Fonso succeeds with the same `gone` value and a new generation. Unknown Fonso, stale approval, and unrelated reserved principal refused. |
| Set a Fonso's avatar (`creature.wild`) | `agent.set_avatar` | Direct; trusted local Desktop can skip the prompt. The reserved executive does not prompt. | Confirmed avatar change; stale approval, declined or unavailable prompt, unknown or retired Fonso, and invalid genome refused. A fresh write without `version` is refused before prompting ([missing-version refusal](avatar-version-refusal.json)). |

`approve_root_confirmed` takes `{root, expected_registration_epoch}`.
`approve_workspace_root_confirmed` requires `{workspaceId, expected_file_id}`
and, when the target advertises `workspace-expected-root/v1`, also accepts
optional `expected_root` with the exact path shown to the operator. Use the
root record's `registrationEpoch` or the workspace's `fileId` from `enumerate`,
respectively. A mismatch refuses `operator_approval_stale` with
`detail: {expected, current}` before prompting. The phone samples show the old
path refusing approval after a rename that preserves `fileId`, and the new path
succeeding with the same `expected_file_id`. Both current and older builds
refuse unknown fields before prompting with `invalid_params` and `detail: null`
(shown in `workspace-checked-strict-shape` with the current field list; builds
before `workspace-expected-root/v1` refuse `expected_root` the same way with
`` unknown field `expected_root`, expected `workspaceId` or `expected_file_id` ``).
The confirmed approval samples also cover retries on already approved folders
and a workspace and project using the same folder path.

An explicit `projectId` must start with `pj-`. The
[reserved prefix refusal](register-project-id-prefix.json) shows `register`
rejecting an `agent:` ID with `reserved_project_id_namespace` before prompting.

There is no standalone project rename method. `register` is an upsert, not an
existence check: a new explicit project ID can register a new project rather
than return an unknown-project refusal. There is no unique project-name
constraint; the name conflict on `assign_workspace` is about a Fonso's
name claim in the destination workspace. The phone samples show
`detail.causes` naming the holder's project for a taken name, naming a Fonso
and its supervisor for one crossing link, and listing the first two links
plus a count of the others for four crossing links. The workspace in a link
cause is the supervisor's workspace, not the move destination.

Clearing a placement keeps the project's folders, approvals, kind and pack.
Omitting `workspaceId` is still `invalid_params`; an empty string is not a clear
operation. The `assign-null` sample previously returned `invalid_params` and
now returns `workspace_required` because Atlas has a live head. The refusal
lists up to 20 live project heads and Fonsos working under them, ordered by
Fonso ID. A shared clear also
refuses `fleet_not_ready` until every computer advertises support.

To create a named workspace, mint an ID in the app and check `enumerate` to
make sure it is unused. It must be nonempty and at most 512 bytes after
trimming; otherwise `assign_workspace` returns `invalid_workspace_id`.
Send `register` without `workspaceId`, then `assign_workspace` with the
project ID, new `workspaceId`, and `workspaceName`. Passing a new ID to
`register` would name the workspace after its ID. Assigning to an existing
ID joins that workspace and ignores `workspaceName`. Workspace names need
not be unique, and there is no workspace rename method.

The phone samples name the existing workspace in `workspaceId`, request an
atomic new workspace and project with `workspace: {name}`, or leave the
project unplaced. The reply returns the selected IDs and a retry with the same
request key replays the reply. An invalid name identifies `field: "name"` for
a single name or `field: "workspace"` for the workspace in a combined request.
The samples replace generated workspace IDs with fixed IDs to keep the files
stable.

For `register` and `agent.rename`, cancel and the handler's 270-second
deadline both return `operator_declined` with the same message and no
detail. When the prompt cannot be shown, the handler returns
`operator_presence_unavailable`, also with no detail. There are two codes,
not three: the timeout is indistinguishable from cancel. A second `register`
while another prompt is held returns `operator_confirmation_busy`.

## Project folders

For **Add a folder…** on an existing project, send `add_root` with `projectId`
and `root`. The confirmed sample adds a checkout and approves it in the same
write. `preview_attach_root` and `attach_root` are a separate flow that matches
a checkout to an existing shared root key. They require the
[shared identity log](../../docs/sharing.md) and are not needed to add a folder
to the selected project.

An already registered folder returns `root_conflict`, with the owning project
ID (`pj-notes` in the sample) in `detail.project_id`.
A missing folder returns `root_not_found`. Both are refused before prompting.
A checkout that changes during confirmation can return `operator_approval_stale`
even after the operator approves. As with `register`, timeout and cancel both
return `operator_declined`; a prompt that cannot be shown returns
`operator_presence_unavailable`.

Refresh with `enumerate {}` after either write. `roots` and `rootRecords` are
both sorted by canonical path, not by when the folder was added. The added
`/fixture/a-atlas` sorts before the two existing folders. There is no primary
folder or protection for the first listed folder in `remove_root`. Both the
second and the first listed folder can be removed while another remains.
With the shared identity log off, removing the last folder returns `last_root`.
With the log on, the last local folder can be removed; the project stays listed
with empty `roots` and `rootRecords` arrays.

`remove_root` takes `projectId` and `root`. None of the recorded Direct removals
asks for confirmation; a paired desktop confirms on the asking computer.
A successful removal retires the folder's binding, deletes its approval, and
revokes worker container registrations attached to that binding. It does not
release a shared repository key or mark the project rootless.

## Rootless projects

Use `register {name, roots: [], workspaceId}` for an existing workspace. For
a newly named workspace, omit `workspaceId` and then call `assign_workspace`
with the returned project ID, the new workspace ID, and `workspaceName`.
`register` and `enumerate` show `rootless: true`. `agent.create` uses the
project ID and its placement, not a local path. Rootless projects cannot
acquire folders: `add_root`, `attach_root`, and `register` with a folder
against that ID refuse `project_rootless`.

With sharing off, repeating the same registration can reuse the project.
A different workspace conflicts; an unrelated project occupying the derived
ID also conflicts. A rooted project with the same name but a different ID
can coexist. The sharing sample records refusal both when a member has not
advertised `project.rootless` and when a second machine already has the
project with the derived ID. Use the existing project rather than retrying
registration in that case. A caller-chosen `projectId` with a `requestKey`
creates the same rootless project: repeating the same body and key replays
the stored reply, repeating with a new key is a `noop`, sending the same ID
with a new name renames it, and sending it with a folder refuses
`project_rootless`. The [explicit-ID sample](rootless-explicit-id.json)
records that sequence for `pj-hiring-plan`.

`register` can also receive a `domain` and confirms the kind in the same
prompt. The default-pack samples call `project.set_default_pack` by project
ID before and after the registry supplies a signed supported default. The
pack read also uses the project ID; no folder is needed. `project.set_default_pack`
is admitted from Direct and the reserved executive without prompting.

## Reproduce and verify

The test fixes the clock and the per-process `incarnation` token, seeds
project and Fonso IDs, and writes fixed checkout markers. To make records
portable, it substitutes
`/fixture/...` paths, fixed filesystem IDs, and fixed registration epochs for
the corresponding scratch values without reserializing the served reply.
The placeholder epochs are numbered per reply; do not compare them across
records to determine whether a binding changed. The `agent.create` record
in `rootless-projects.json` substitutes a fixed ID for the allocated Fonso ID
and draws a fixed test avatar.
Each recorder test uses a separate scratch store; `list.json` and
`field-notes.json` come from the same test. `SHA256SUMS` lists the digests
of the JSON files relative to this directory.
`paired-approval-prompts.json` records `{method, params, prompt}` with the same
request substitutions and the summary delivered to Desktop. The prompt replaces
the scratch directory with `~/fixture`, uses forward slashes on every platform,
and shows `000000` as the code. A path that isn't shown whole is followed by
`(path 3f9a2c)`, the first six digits of the SHA-256 of the full path, so that
two folders that look alike can be told apart.

From the repository root, regenerate with:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- served_vectors::projects_place:: --nocapture
```

Refresh the manifest with `sha256sum *.json > SHA256SUMS` in this directory.
Without `ENTO_WRITE_SERVED_VECTORS=1`, the same test filter byte-compares the
records with the published files.
