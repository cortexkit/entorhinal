# Projects and roots

A Fonso is your long-lived AI partner.

How to register projects, approve their checkouts, attach a checkout on a
second machine, repair a replaced checkout and choose which git remotes a root
owns. Every command here talks to the running module through the subc daemon.
The admission rules are in [module-surface.md](module-surface.md).

## Concepts

- **Project.** A durable id (`pj-…`) and a name. The id never changes, even
  when its folders move.
- **Implicit project.** A directory that is not inside any registered project
  still resolves, to an id derived from its path (`pj-implicit1-…`). It is
  marked `NOT REGISTERED` and authorizes nothing.
- **Root.** A registered folder of a project. A project can have several.
  Root paths are local to each machine. A rootless project has no folders
  on any machine, and cannot acquire one later.
- **Binding.** Which checkout or plain folder a root currently is. A Git
  checkout uses a random token in `cortexkit-root-incarnation` in the Git
  common directory. A plain folder uses its canonical path, file ID, and
  volume UUID when available. Both have a registration epoch. A root's
  identity is one of `bound` (the identity on disk matches), `unbound` (never
  bound), `replaced` (the identity changed), or `unverifiable` (the identity
  cannot be read).
- **Approval.** Permission for autonomous work in a root. It belongs to one
  registration epoch, so it never carries over to a replaced folder or to a
  root removed and added again. States: `approved`, `unapproved`.
- **Worker container.** A folder of worktrees derived from a root, attached to
  that root's current approved binding with `attach_derived_parent`. There is
  no `ck` command for it; the executive attaches containers.
- **Workspace.** A named group of projects, with an optional root folder the
  operator sets.

Exit codes for every `ck projects` and `ck workspaces` command: 0 success, 2
transport failure, 3 refused by the registry (the message starts with the
refusal code), 64 usage error. Directories may be relative. Most commands
canonicalize them before sending them; `relocate` keeps their spelling for the
registry to check. `rebind` sends a missing registered path to
the registry so it can report why the folder cannot be bound.

Trusted Alfonso Desktop skips Verify it's you when registering a
project, attaching or adding a root, approving project folders (including in a
batch), or setting or approving a workspace root. The registry still validates
the change before asking the daemon to confirm and checks it again before
committing. The `ck` commands below still ask you to verify it's you when needed.

A paired Alfonso Desktop or paired phone can attach a folder or approve a
project folder, a batch of projects, or a workspace root on another computer.
The app shows the target computer and asks you to verify it's you on the device you are
using. The target checks the exact folder binding and records its own approval;
approval on one computer does not approve any other computer's folder. If the
binding or workspace folder identity changed during confirmation, the target
refuses `operator_approval_stale`. If an approval reply is lost, check the
approval state with `enumerate` on the target computer.

## Use a copied database

If you copied the database from another computer, you can read it here but
can't make changes until you run `ck projects adopt-store`. If sharing was on,
the command must reach the same shared list both before and after you verify
it's you. If it can't, the database is left unchanged. If sharing was off,
your projects remain in the database after adoption, but the other computer's
folder approvals and permissions are cleared. See [A database copied from another computer](module/entorhinal.md#a-database-copied-from-another-computer)
for what to do next.

## See which computers have folders

`project.computers {}` lists the current fleet computers that report project
or workspace folders, with their display names when known. A project can
show sorted root keys and also an unkeyed folder on the same computer. A
workspace has no keys. Rootless projects and projects with no reported
folders are omitted. The reply never contains a path or approval, and can lag
a folder change while sharing catches up. With sharing off it lists only
this computer.

## Register a project

```sh
ck projects register my-app ~/src/my-app
```

When you register from `ck`, the registry validates the registration before the
daemon asks you to verify it's you, naming the project and folder. On approval
the project gets its id, and the registry binds and approves the folder for
Fonsos on this computer in the same transaction. A Git checkout binds to its
Git token; a plain folder outside a Git repository binds to its canonical path
and filesystem identity. If registration can proceed but binding cannot, the
reply reports `left unapproved` and why.
A Fonso's registration tool also approves a bindable folder when the person
answers this call's consent card. A standing grant does not approve the folder.

Callers of the module's `register` operation can supply a hand-chosen
`projectId` such as `pj-my-app`. It must start with `pj-` and cannot use the
reserved `pj-implicit<digits>-` namespace. Other prefixes are reserved for
consumers rather than registered projects.

For a project with no folder, such as a personal assistant's project, use:

```sh
ck projects register Personal --no-folder --workspace wk-personal
```

`--workspace` takes a workspace ID, not a display name. You can omit it and
place the project later with `ck workspaces assign <project-id> <workspace-id>`.
A project must be placed before it can have a head Fonso. Registration still
asks you to verify it's you from `ck`, but there is no checkout to bind or approve.
The Fonso tool `projects_register` still requires a folder.

A rootless project is marked `rootless: true` in JSON listings. An empty list
of local folders alone does not mean a project is rootless. Adding or attaching
a folder to a rootless project refuses `project_rootless`; create a separate
project for the folder. If identity sharing is on, every member computer must
advertise rootless support before registration can write. Update the computers
listed by `peer_build_too_old` and try again.

With sharing off, repeating the same rootless registration keeps the project ID
and does not move the project. If you request another workspace, the registry
names the existing placement in `workspace_conflict`; use `ck workspaces assign`
to move it. With sharing on, a fresh registration using the same derived ID
refuses with `project_id_occupied` and names the existing project. Reuse that
project or choose a different name. A rooted project with the same display name
does not block a rootless registration with a different ID.

`ck projects list` includes rootless projects, but no directory resolves to
one. Read their domain and memory pack by ID (`ck projects kind show` and
`ck projects pack show`).

Verify:

```sh
ck projects resolve ~/src/my-app     # project id, name, workspace
ck projects trust ~/src/my-app       # each root's identity and approval
```

A linked git worktree outside registered roots and worker containers resolves to
its main checkout's project when its shared git common directory contains a token
held by a current registered binding. The reply uses `via: "worktree"`, keeps the
queried path in `canonicalRoot`, and names the main root in `worktreeOf`. Workspace
fields follow the project, but root approval and binding fields are omitted: a
worktree is not approved merely because its main checkout is. Missing, unreadable
or unmatched tokens (including retired bindings) leave the path implicit.

## Reconnect a moved folder

After moving or renaming a project folder on disk, pick **Locate folder...** in
Alfonso Desktop, or run:

```sh
ck projects relocate pj-0123456789abcdef /work/orchard /work/orchard-2027
```

Use the old registered path and the existing, canonical new path. This replaces
the registration, not the files. Your project ID, workspace, Fonsos, and
project memories stay the same. The registry's recorded folder links for open
sessions under the old path update to the new path unless they belong to a
separate registered root.

Verify it's you approves the new location in one step, even in trusted local
Desktop or if you already added the destination as another root of the same
project. Paired Desktop asks on the device you are using. The change is local
and does not change repository ownership. If the registry cannot prove the
destination matches, review it and retry with `--confirm-token <token>` from
`different_target`. Do not reuse a stale token: review the current folder and,
if one is returned, use the new token. With `root_busy`, wait for moves,
archives, or active sessions to finish, or for session liveness to be known.

In 0.1.187, relocation is available only when Agent Coordination is neither
configured nor running on this computer. If Agents and Projects cannot verify
that, it stops before Verify it's you with `chats_cannot_follow`. Follow the
message to wait for Agent Coordination to start, update Agent Coordination, or
update Agents and Projects.

Your permissions and "Don't allow" rules for this project move with it.
If you watch files or Git repositories in the old folder, set up those watches
again for the new folder.

Use `--expected-revision <rev>` with the old folder's `registrationRevision`
from `ck projects list --json` to refuse if its registration changed, and
`--request-key <key>` to retry the same request if its reply is lost. For the
machine-readable success reply use `--json`.

| Root record field (`enumerate`, `resolve`) | Meaning |
| --- | --- |
| `replacedRoots` | Previous paths for this registered folder, oldest first. It excludes the current path, keeps at most 16 distinct paths, and is omitted if empty. |
| `registrationRevision` (`enumerate` only) | Opaque guard that identifies the registration even if the folder is missing or unbound. |

## Remove a project or workspace

**Remove project…** removes the registration and retires its folder bindings
and approvals. Its workspace stays, even if this was the last project. **Remove
workspace…** removes the workspace and its folder registration; its projects
stay registered with no workspace. Neither action deletes, moves, or edits any
folder or file. The change reaches the fleet if identity sharing is on, and only
this computer if sharing is off.

```sh
ck projects remove <project-id>
ck workspaces remove <workspace-id>
```

These commands print the preview and use the same Verify it's you step as the
apps. They never remove a registration just by showing its preview.

The app reads `project.remove_preview` or `workspace.remove_preview` before
offering Verify it's you. `computers` shows where folders will stop being
registered; it includes the actual local folder count for a project, and the
counts reported by other computers when sharing is on. `effects` entries have a
`code` and, for counted effects, a positive `count`. The previews use these codes
in order, omitting ones that do not apply:

- Project: `registration_removed`, `folders_kept`, `workspace_kept`,
  `project_kind_cleared`, `memory_pack_cleared`, `catalog_uses_removed` (count),
  `folder_approvals_removed` (local count), `project_expertise_cleared`,
  `retired_alfonsos_kept` (count; their records and history stay).
- Workspace: `workspace_removed`, `projects_unplaced` (count),
  `workspace_folder_kept`, `workspace_folder_approval_removed`,
  `workspace_expertise_cleared`.

A working or archived Fonso blocks removal (`bound_by_live_agent`). Move or
retire a working Fonso first. An archived Fonso still belongs to the project:
bring it back or retire it before removing the project. The refusal lists the
Fonsos in `detail.agents`, including `state: "archived"` for archived Fonsos.
An in-progress folder job for the target also blocks it (`folder_job_running`,
with `detail.job_ids`). The registry checks the plan before asking and again
after you verify it's you. If it returns `operator_approval_stale`, read a new preview
before asking again. Verify it's you appears even in trusted Alfonso Desktop, and
appears on the paired desktop or phone that asked. If the reply is lost, retry
with the same request key and arguments, or use `enumerate` to check that the
registration is gone.

If a removal arrives from another computer while a folder job is registering
its checkout, the job fails rather than recreating the missing project or
workspace. The checkout already made by the job is kept.

## Merge project registrations

`project.merge_preview` reviews the source and successor, and `project.merge`
confirms before removing the source registration. The successor takes over the
source's folder registrations and aliases; folders and files stay in place.
The preview reports `registration_merged`, `folders_reassigned` (reported
folder count when positive), `folders_kept`, and `aliases_kept`, followed by the
other applicable effects from the project removal preview. There is no merge
command in `ck projects`.

## Create or clone a project folder in the app

Choose an empty folder, a repository from a connected GitHub installation, or
a public `https://` Git address. The app shows where the folder will go before
starting. First set and approve the workspace's folder on this computer if it
doesn't have one. The new folder is made inside that folder; an existing file
or folder is never replaced. The name must work on Windows, macOS, and Linux.

An empty folder starts with Git initialized and no commits. Cloning uses this
computer's Git without its user configuration, hooks, prompts, or credential
helpers. Submodules and LFS objects are not downloaded; a finished job tells
the app if the checkout uses either. Turn on GitHub repository access before
cloning from a connected GitHub installation. No separate permission setup is
needed. Git uses temporary access to the selected repository only for that
clone and does not save it with the folder. Empty folders and public URLs work
without connecting a GitHub account.

When the checkout is ready, it is registered, bound, and approved on this
computer without another Verify it's you. To get an existing project on this computer,
choose that project and the same source; its recorded root key must match.
Key ownership follows the same rules as hand-registered folders.

Failed and cancelled downloads normally remove their partial copies. If Git is
not installed, the app receives `git_missing`; if a public server requires credentials, it
receives `url_not_public`. A full disk fails with `disk_full`. Other Git
failures report `clone_failed`; output from a Git process that received a
credential is not returned. GitHub failures can also report
`installation_not_bound`, `repository_not_in_installation`,
`permission_not_accepted`, or `installation_suspended`. If the job reports
`account_sign_in_required`, sign in before retrying. If it reports `rate_limited`,
wait before retrying. `github_unavailable` means access is off or the vault
couldn't provide GitHub access at the time.

If the main computer isn't ready to register a finished clone, the app keeps
the folder and tries again for up to 30 minutes. It waits 2 seconds, then 5,
then 15, and then one minute between further attempts. If you cancel while the
job is waiting to try again, or if it gives up, the app shows where it kept the
folder. You can use **Add folder** to register it without downloading it again.
Other refusals stop the job right away. The folder is then removed, unless the
job had already waited with it or the project or workspace was removed; in those
cases the app keeps the folder and shows its location.

If registration may already have gone through, the job keeps running and can't
be cancelled until the main computer confirms the result, even after a restart.
Don't move the folder or try to add it again while the app is still registering
it. If the app restarts before a finished folder was sent for registration, it
won't start a new registration. It shows where the folder was kept so you can
add it yourself. A download that wasn't finished is cleaned up instead.

## Approve a project for autonomous work

```sh
ck projects approve ~/src/my-app
```

In `ck`, one Verify it's you names the project and all of its roots. Approval is
refused before you are asked to verify it's you unless every root is identified (`bound`);
`root_not_bound` names the root that needs repair. The text reply names each
folder and project (`approved <root> (project <name>, <id>)`); already approved
roots add `(unchanged)`. `unapprove` prints `unapproved` with the same folder
and project identity. Unapproving does not ask you to verify it's you.

To approve several named projects together, pass more than one path:

```sh
ck projects approve ~/src/my-app ~/src/another-app
```

The command lists the folders awaiting approval and any projects that are
already approved before it asks you to verify it's you once. Each named project is
counted once, up to 100 projects. It does not ask if every project is already
approved. If a folder cannot be approved, the command reports why and no folders
are approved; for an unbound folder, run `ck projects rebind <dir>` first.
Use `--json` for the reply as JSON.

For writes that need Verify it's you, `operator_declined` means the operator
declined or the registry withdrew the request. `operator_presence_unavailable`
means Verify it's you got no answer or couldn't be shown. `operator_approval_stale`
means the project or checkout changed while Verify it's you was open. None of
these refusals grants folder approval.

When the text that Verify it's you shows for a project or workspace folder would otherwise exceed 200
characters, it shows the home directory as `~` and, if needed, replaces
middle path components with `…`. It keeps each final folder name whole and
stores the full paths. If the text still cannot fit, the write refuses with
`operator_summary_too_long`.

Verify: `ck projects trust ~/src/my-app` shows `approved` on every root.

Reverse: `ck projects unapprove ~/src/my-app`.

## Add another root

```sh
ck projects add-root <project-id> ~/src/my-app-docs
```

`ck projects add-root` asks you to verify it's you and approves the new root in
the same transaction if it can be bound. Reverse:
`ck projects remove-root <project-id> ~/src/my-app-docs`, which retires its
binding and any worker containers attached to it. Removing a project's last
root is refused (`last_root`); remove the project instead.

## Repair a replaced folder

When a checkout at a registered path is replaced or a different folder
appears at that path, the root reads `replaced` and is no longer approved.
A copy does not carry a plain folder's approval with it.

Running `git init` in the same registered plain folder keeps its binding and
any existing approval. Entorhinal installs the checkout token automatically;
there is no need to rebind or approve again. An unapproved folder stays
unapproved. This does not apply to a symlink to another folder, a checkout
that already carries another binding's token, or a Git-bound root whose Git
metadata was replaced.

```sh
ck projects trust ~/src/my-app       # identity: replaced
ck projects rebind ~/src/my-app
ck projects approve ~/src/my-app
```

`rebind` binds the folder that is there now, keeping the project id. It never
approves; it prints the `ck projects approve` command to run. On an intact
binding it changes nothing. If the folder or its Git identity cannot be read,
it refuses `root_identity_unverifiable` with the reason. To link a folder
inside a Git checkout, register the checkout's top-level folder instead.

A Git-bound root whose Git metadata was removed is `unverifiable` and no
longer approved. Restore the metadata if it was removed by mistake. If you
intentionally turned the root into a plain folder, run `rebind` to give it a
new plain-folder binding and then approve it separately.

Verify: `ck projects trust` shows `bound` and `approved`.

## Attach a checkout on another machine

With the shared identity log enabled ([sharing.md](sharing.md)), projects
registered on one machine appear on the others, without folders. Each root has a
machine-neutral **root key**: `owner/repo` from its owned GitHub remote, or a
label. To give a shared project a folder on this machine:

```sh
ck projects attach ~/src/my-app                     # preview: matched project and key
ck projects attach ~/src/my-app --yes               # attach after you verify it's you
```

`--yes` requests the write; it does not skip Verify it's you. The
checkout is approved on this computer if it can be bound. A checkout with an
owned GitHub remote matches the project that holds its
`owner/repo` key; `--project <id>` is then only a cross-check, and a different
project refuses `root_key_conflict`. A checkout without one needs both
`--label <L>` and `--project <id>`, naming a label key that project already
has. Attaching refuses `identity_log_disabled` while the shared identity log
is off,
`root_key_not_found` when no project has the key, and `remotes_unreadable`
when the checkout's git config cannot be read. A checkout whose `owner/repo`
already belongs to another project cannot be registered as a new one
(`root_key_exists`); attach it instead.

Reverse: `ck projects remove-root <project-id> ~/src/my-app`.

## Choose which remotes a root owns

By default a root owns its `origin` remote. Owned remotes are how
`resolve_remote` finds the project for a GitHub repository and how the root
key is chosen.

```sh
ck projects owned-remotes ~/src/my-app origin upstream   # exactly these
ck projects owned-remotes ~/src/my-app --none            # none
ck projects owned-remotes ~/src/my-app --default         # back to origin
```

A bare `ck projects owned-remotes <root>` with no names is refused, so owning
nothing must be asked for by name. The names are stored; the repositories they
point to are read from the checkout's git config each time. Only remote URLs
written directly in the repository's common `config` are read: conditional
includes (`includeIf`) and URL rewrites (`insteadOf`) are not supported. A root
under a folder macOS protects needs Files & Folders access for entorhinal (see
[SECURITY.md](../SECURITY.md)); without it the root reports a `remotesError`.

Verify: `ck projects trust ~/src/my-app --json` lists each remote and whether
it is owned.

## Fill a missing repository key

If a root was registered before its GitHub remote existed, fill its missing
machine-neutral key after adding the remote:

```sh
ck projects refresh-key ~/src/my-app
```

The command uses the root's current owned remotes, just as adding a root does.
It preserves the checkout binding and operator approval, so there is no need to
remove and add the root again. An identical key is a no-op; an existing different
key cannot be replaced. The command refuses if the root owns no GitHub remote
or another project already holds the key.

## Workspaces

```sh
ck workspaces list
ck workspaces assign <project-id> <workspace-id>
ck workspaces root <workspace-id> ~/src  # set-root is also accepted
ck workspaces approve <workspace-id>
ck workspaces unapprove <workspace-id>
ck workspaces clear-root <workspace-id>
```

`assign` moves the project if it is already in another workspace. If the
project has a live head or hirees, their name claims move with it; from `ck`
that change needs Verify it's you, and it is refused if a moving name is taken in the
target workspace. A workspace root is only what the operator sets; when none is
set, none is reported.

Setting a root approves the folder if its filesystem identity can be read.
From `ck`, setting a root or running `approve` for an existing root asks you to verify it's you;
trusted Alfonso Desktop does not. Roots recorded before workspace approval was
introduced start unapproved. A replacement folder at the same path must be
approved again. Approval stays on this machine.
`unapprove` revokes it without removing the path; `clear-root` removes both.
Neither asks. When `ck` cannot ask you to verify it's you, setting or approving a
workspace root is refused.

When a stable volume UUID is available, a workspace root keeps its approval
across device renumbering only if its path, volume UUID, and inode still
match. The registry records the new device number at startup. Existing
approvals learn a volume UUID at startup only if their full file ID still
matches; otherwise they need a new approval. Where no UUID is available,
approval still requires an exact file ID match. The `fileId` in replies is
always the current filesystem ID, not the UUID. Plain project folders use the
same identity and startup refresh rules; Git projects and worktrees still use
the checkout token instead. Startup binds registered roots that have no
binding yet, but does not approve them or rebind replaced roots.

Reverse: assign the project back, or run
`ck workspaces clear-root <workspace-id>`.

## Check the store

```sh
ck projects verify
```

Replays the journal on a private copy and compares every derived table,
without writing. A clean store reports `ok: true`. Drift can be repaired with
the `rebuild` operation, which replays the journal onto the live tables. There
is no `ck` command for `rebuild`; it is a recovery operation on the module
surface. See [data-model.md](data-model.md#4-verify-and-rebuild).

## A store restored from another machine

Entorhinal records the daemon's machine id in its store. If a restored store
belongs to another machine, health reports `storeOrigin: "foreign"` and the module
is degraded. Reads still work, but claims are unknown. Persistent writes are
refused with `store_from_another_machine`. Background log sync, claims, roles,
moves and catalog refresh are blocked.
The session-liveness feed still updates its in-memory mirror.

Run `ck projects adopt-store` and approve at Verify it's you to use the store
here. Local identity, approvals, binding tokens, caches, moves, sessions, consent
and catalog-local state are cleared. If sharing was off, projects and folder
paths stay; re-bind and re-approve folders. If sharing was on, the registry is
reset too: run `ck projects log enable` to rejoin and restore shared identities,
then `ck projects attach` and re-approve folders. The journal is retained.

After a deliberate `ck machine adopt` on the **same hardware**, use
`ck projects adopt-store --same-machine` instead. It also requires Verify it's you,
but only records the new machine id: nothing is cleared. Both `adopt-store`
forms require a foreign store. Older daemons that supply no machine id run
normally with `storeOrigin: "unchecked"`; entorhinal never invents an id.
Copying the daemon's machine-id file along with the store cannot be detected
by this guard.
