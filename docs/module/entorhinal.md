# Fonsos and Projects

Fonsos and Projects keeps track of your projects, workspaces and Fonsos on
each of your computers. A Fonso is your long-lived AI partner: Fonsos and
Projects knows which project a folder belongs to, which folders you have
approved for Fonsos to work in, and which computer each Fonso lives on. It
keeps your computers in sync through your main computer, and it moves a Fonso
from one computer to another when you ask. It also keeps the packages your
Fonsos install. Its module id is `entorhinal`.

## What it does

For you, it:

- Gives every project a lasting id, so the project keeps its identity when you
  move, rename or clone its folder again.
- Records which folders belong to each project, and whether you approved them
  for Fonsos to work in on this computer.
- Groups projects into workspaces.
- Keeps each Fonso's name, role, tag, labels and avatar.
- Tracks which computer holds each Fonso, moves an idle Fonso to another of your
  computers, and archives and restores Fonsos.
- Keeps projects, workspaces, Fonsos and computer names in sync between your
  computers through your main computer, signed and encrypted.
- Gives Fonsos tools to create workspaces, projects and hires, with your
  consent.
- Keeps the package catalog on this computer: the registries you trust, the
  verified package files, and the packages each Fonso has installed.
- Keeps your profile (your name, how you like to be addressed, and your
  expertise) and keeps it in sync with your other computers.

Other modules rely on it:

- **Agent Coordination** starts and ends Fonso sessions, keeps a copy of Fonso
  identity, attaches worker folders to projects, and activates the packages a
  Fonso installs.
- **Context and Memory Manager** keys project memories on project ids, reads
  project context, and finds chats that belonged to Fonsos that were retired or
  merged.
- **Model Runner**, **Chat Views** and **Automations** keep data for each Fonso.
  That data travels with the Fonso when it moves or is archived.
- **Third-Party Harnesses** register their sessions, so each session is linked
  to its Fonso.
- **Connected Devices** lets your apps see your Fonsos and where they are, read
  and change your profile, and read the record of Fonso tool actions.
- **Approvals** shows the confirmation cards for Fonso tool actions and package
  installs on your phone, and lists and revokes standing permissions.
- **Credential Vault** signs the packages you publish and holds the keys used
  when this computer syncs with another main computer.
- **Backup and Restore** carries a Fonso's data during moves and archives, and
  backs up the Fonsos and Projects database.
- **Service Connections** reads which computer holds a role, and which git
  remotes each project folder owns.

## How to use it

Every command talks to the module through the CortexKit service. Folders can
be relative paths. Many changes ask you to verify it's you first; see
[Security](#security).

### Let Fonsos work on a computer that was removed

This computer's Fonsos rest when it learns that someone removed it from your
account. You can still read their chats. Until the computer hears about the
removal, the Fonsos keep working. If you choose Leave on this computer, they
keep working here as usual.

Add the computer to your account again to let the Fonsos go on automatically,
or choose **Let them work here** on that computer and verify it's you. From
its terminal, you can also run `ck agents end-rest`. If the Fonsos already
work on another computer, they could work in both places.

### Register a project folder and approve it

```sh
ck projects register my-app ~/src/my-app
```

Verify it's you. The project gets its id. If the folder is a Git checkout's
top-level folder or a plain folder of its own, it is linked to the project
and approved for Fonsos on this computer at the same time. A folder that
can't be linked to a project (for example, a subfolder inside a Git checkout
or an unreadable folder) is still registered, but left unapproved, and the
reply says why.

To approve a project's folders later, or several projects at once:

```sh
ck projects approve ~/src/my-app
ck projects approve ~/src/my-app ~/src/another-app
```

Check the result with `ck projects trust ~/src/my-app`: every folder should show
`bound` and `approved`. To withdraw approval, run
`ck projects unapprove ~/src/my-app`. Withdrawing doesn't ask you to verify it's you.

To add another folder to a project, run
`ck projects add-root <project-id> ~/src/my-app-docs`.

### Add a folder to a workspace

A workspace groups projects. It can also have one folder of its own:

```sh
ck workspaces list
ck workspaces root <workspace-id> ~/src
ck workspaces assign <project-id> <workspace-id>
```

`root` sets the workspace's folder and approves it after you verify it's you. `assign`
puts a project in a workspace, and moves it if it was in another one. The
workspace folder and its approval stay on this computer.

### See which project a folder belongs to

```sh
ck projects resolve ~/src/my-app
```

The reply names the project id, its name and its workspace. A folder that isn't
inside any registered project is marked `NOT REGISTERED`, and Fonsos get no
permissions from it.

### List and rename Fonsos

```sh
ck agents list
ck agents list --project <project-id>
ck agents show Ada
ck agents rename Ada Ada-2
```

You can name a Fonso by its id or by its name (optionally `workspace/name`).
Every change to a Fonso asks you to verify it's you first. To change a Fonso's
tag or labels, use `ck agents tag` and `ck agents labels`.

### See where a Fonso runs

```sh
ck agents where Ada
```

The answer says whether the location is known and which computer holds the
Fonso. This computer keeps Fonso locations in sync with your main computer all
the time, so the answer never waits for the network.

### Move a Fonso to another computer

Before you start:

- Both computers are in sync (see
  [Keep your computers in sync](#keep-your-computers-in-sync)).
- The other computer has a name. Name each computer on that computer with
  `ck projects log name "Studio"`.
- This computer holds the Fonso (`ck agents where` names it).
- The Fonso is idle: none of its sessions is running.

```sh
ck agents move Ada --to Studio
ck agents moves
```

Verify it's you. The move then runs in the background on both computers.
`ck agents moves` lists open moves and the last 32 finished ones. To cancel a
move before the Fonso starts arriving on the other computer, run
`ck agents move-abort <cut_id>` with the id that `ck agents moves` shows.
When the move is done, `ck agents where Ada` names the new computer. Until
shared permissions are turned on, the Fonso's plugins (and what you allowed or
forbade there) have to be turned on again on the new computer.

### Archive and bring back a Fonso

Archiving keeps the Fonso's identity, but stores its data in an archive file
instead of on a computer. Restoring brings that archive back onto a computer.
Both wait until the Fonso is idle. There is no `ck agents` command for archiving
or restoring. Agent Coordination can start them, and a request made directly on
this computer asks you to verify it's you. An archive or restore can be cancelled
until the Fonso's location starts to change.

Retiring a Fonso is different: `ck agents retire Ada` is permanent, and a
retired Fonso can't be brought back.

### Install a package

Fonsos install packages for themselves with their package tools. Fonsos and
Projects finds the package and the packages it needs, checks their signatures,
and asks the modules that use them to check them too. You then get one
confirmation card on your phone through Approvals. You can approve once, deny,
or, when the card offers it, always trust that publisher for installs.

Packages come from the registries you trust on this computer:

```sh
ck packages registry list
ck packages registry add <url> --scope <@scope> --key-id <id> --public-key <64 hex>
```

Adding, changing or removing a registry asks you to verify it's you.

### Keep your computers in sync

Syncing is off until you turn it on. On your first computer:

```sh
ck projects log enable
ck projects log status
```

Verify it's you. A computer with no projects, workspaces or Fonsos of its own
gets in sync with your main computer by itself, or at once when you run
`ck projects log enable`. Then give each project a folder on that computer:

```sh
ck projects attach ~/src/my-app          # preview the matched project
ck projects attach ~/src/my-app --yes    # attach after you verify it's you
```

To sync with another main computer, run `ck hub join <computer>` on the computer
that gives up its own one, naming a computer of the group it should sync with
(its name or fingerprint). When that main computer already belongs to a
different group of computers, Fonsos and Projects prepares a review first. The review shows how projects and Fonsos will
merge. Only the Fonsos this computer holds come along; every other Fonso stays
with the old group. If this computer has archived Fonsos, or a Fonso that comes
along is archived on the computers you want to sync with, restore them first.
Nothing changes until you approve the review at Verify it's you. Declining
leaves this computer as it was. After you approve, and until any key changes,
`ck hub join --cancel` stops the sync and leaves this computer as it was.

## Features

- **Projects that keep their identity.** A project's id never changes, even when
  its folders move or the repository is cloned again.
- **Folder approval tied to the checkout.** Approving a folder trusts the exact
  checkout that is there. If the folder is deleted and cloned again, or replaced
  by another repository, its approval is gone. Run `ck projects rebind <folder>`
  and approve it again.
- **Linked worktrees.** A linked Git worktree outside your registered folders
  resolves to its main checkout's project, but it is not approved just because
  the main checkout is.
- **Workspaces.** Fonso names are unique within a workspace.
- **Fonso roles.** A Fonso is an `assistant`, a `workspace-head`, a `head` (at
  most one per project) or a `hiree` working under a head.
- **Hiring by approval.** Heads can propose hires for their project. Prefrontal
  shows you an approval card and creates the hiree only after you approve.
- **Moves that carry the Fonso's data.** Each module that keeps data for the
  Fonso hands it over, and the Fonso only becomes active on the new computer
  once its data has arrived. Until shared permissions are turned on, the
  Fonso's plugins and what you allowed or forbade there have to be set up again
  on the new computer.
- **Lid-close moves.** Backup and Restore can move an idle Fonso off a computer
  when its lid closes, only if you turn this on for that computer with
  `ck agents lid-close-moves on`. It is off by default.
- **Roles.** Some jobs run on only one of your computers at a time.
  `ck roles read <role>` shows which computer holds a role, and `ck roles take`
  moves it to this one after you verify it's you. Each CortexKit module lists
  the jobs it runs this way in its manifest, under `role-lease/v1`, and may hold
  only those. A third-party module's list is ignored, and a job two modules
  both list goes to neither until one of them drops it. If a module stops
  listing a job while it holds it, this computer lets the job go, so another
  computer can take it. Magic Context keeps its built-in job (`dreamer.*`)
  until it lists its own; `connector_home` has no built-in owner, so Plexus
  must list it in its manifest like any other module.
  The [module surface](../module-surface.md) describes the declaration.
- **Memory packs.** A project can record a memory pack, a package from a
  trusted publisher that gives Context and Memory Manager a memory profile for
  the project. It can also record a memory domain, a package-style name
  (`@scope/name`) passed on to Context and Memory Manager. Set them with
  `ck projects pack` and `ck projects domain`.
- **Workspace policy.** Magic Context reads `.cortexkit/WORKSPACE.md` from the
  workspace's approved folder.
- **Publishing packages.** `ck packages publish` signs a package with a key held
  by Credential Vault. Fonsos and Projects never holds the signing key.
- **Verify it's you.** Before many changes, the CortexKit service asks you to
  verify it's you. How it asks differs by platform, for example:
  - macOS: Touch ID, or your account password when Touch ID isn't available.
  - Windows: Windows Hello.
  - Linux: a polkit dialog that asks for your own password. `ck setup`
    installs the polkit action this needs, which takes an administrator.

  If the computer can't ask you to verify it's you, the change is refused with
  `operator_presence_unavailable`.
- **Protected folders on macOS.** A project folder under Desktop, Documents,
  Downloads or iCloud Drive needs Files & Folders access for Fonsos and Projects
  before it can read the folder's Git remotes.

## Security

### What it can reach

- It opens no network ports of its own. Other modules and the `ck` commands
  reach it only through the CortexKit service.
- The only network connections it makes itself are HTTPS requests to the
  package registries you added. It checks every request and redirect against
  the registry's address.
- It talks to your main computer, Credential Vault, Backup and Restore and
  Approvals through the service.
- It reads each registered folder's Git metadata to identify the checkout and
  its remotes. It runs no other programs.
- When it binds a Git checkout, it writes one small file,
  `cortexkit-root-incarnation`, inside that checkout's Git folder. This is how
  it notices that a checkout was replaced, and it is never part of your tracked
  files. For a plain folder, it records the folder's file identity in its own
  database instead.

### What it stores and where

- One database on this computer, in a folder the CortexKit service chooses.
  The folder and its files can be opened only by your user account.
- Package files are kept next to the database and checked again every time they
  are read.
- Folder paths, folder approvals, workspace folders, standing permissions, hire
  caps, package trust and move progress never leave this computer.

### What stays in sync between your computers

When syncing is on, these stay in sync through your main computer: projects,
workspaces, which workspace each project is in, repository keys (a name for
each project folder that is the same on every computer, such as `owner/repo`
from its GitHub remote), project memory packs, Fonsos and their names,
computer names, the packages each Fonso has installed, and your profile. Each
change is signed and encrypted. Every computer checks a change before it uses
it. Nothing received from another computer can approve a folder or grant a
permission on this one.

When a Fonso moves or is archived, its data travels through Backup and
Restore, separately from what stays in sync.

### What asks you to verify it's you

Verify it's you names the exact change. Only one such request is open at a
time, and it gives up after about four and a half minutes. These ask first:

- registering a project, adding or attaching a folder, and approving folders;
- setting or approving a workspace folder;
- every change to a Fonso from `ck agents`, including moves, cancelling a
  move and the lid-close setting;
- turning on syncing, adopting a copied database, taking a role, and syncing
  with another main computer;
- adding, changing or removing a package registry, trusting a publisher, and
  publishing a package;
- setting or clearing a project's memory pack, and setting or clearing its
  memory domain;
- changing your profile through a request made directly on this computer.

Withdrawing a folder approval or clearing a workspace folder doesn't ask.

Fonso tool actions, such as creating a project or hiring a Fonso, show a card
on your phone through Approvals instead, unless a standing permission already
covers them.

### Known limits

- It trusts the CortexKit service to identify callers and to ask you to verify
  it's you. A compromised CortexKit service could make it accept any change.
- Another program running as your user account can open the database or the
  checkout marker file directly. The checks guard against mistakes by other
  modules, not against your own account.
- The database must be on a local disk. Network shares are not supported.
- It can't tell when the CortexKit service's machine id file was copied
  together with the database.
- Once syncing is on, there is no way to turn it off.
- A retired Fonso can't be brought back.

## Settings

Fonsos and Projects has no settings file. You change its behaviour with
commands: `ck agents lid-close-moves`,
`ck projects owned-remotes`, `ck projects log name` and
`ck packages registry`.

## Commands

Every command accepts `--subc <path>` (the service connection file; the usual
one is found automatically) and `--json` (the raw reply instead of the
formatted text). `--help` explains a command without running it.

### `ck projects`

| Command | What it does |
|---|---|
| `list [workspace]` | List projects, optionally only those in one workspace. |
| `resolve <dir>` | Show which project a folder belongs to. |
| `register <name> <dir>` | Register a project and approve its folder after you verify it's you. |
| `domain <project-id> <@scope/name> \| --clear` | Set or clear the project's memory domain after you verify it's you. |
| `kind show <project-id>` | Show the project's recorded kind (memory domain). |
| `kind set <project-id> <domain>` | Set the project's kind after you verify it's you. |
| `kind clear <project-id>` | Clear the project's kind after you verify it's you. |
| `kind list` | List kinds from signed defaults and installed project packs. |
| `kind seed <domain>` | Preview projects without a kind, then set them after you verify it's you once. |
| `pack show\|clear <project-id>` | Show or clear the project's recorded memory pack. |
| `pack set <project-id> <name[@version]>` | Check and set a memory pack after you verify it's you. |
| `pack seed` | Preview the memory packs to set for your projects, then set them after you verify it's you. |
| `remove <project-id>` | Review and confirm removing a project registration, keeping all folders and files. |
| `add-root <project> <dir>` | Add and approve another folder after you verify it's you. |
| `refresh-key <dir>` | Fill a folder's missing repository key, keeping its approval. |
| `attach <path> [--project ID] [--label L] [--yes]` | Preview which project from your other computers a folder matches; `--yes` attaches it after you verify it's you. |
| `remove-root <project> <dir>` | Remove one folder from a project. |
| `move-root <dir> --to-new-project <name>` | Move a folder and its key into a new project. |
| `rebind <dir>` | Bind a replaced checkout again (approve it afterwards). |
| `owned-remotes <root> <name>...` | Make the folder own exactly these Git remotes. |
| `owned-remotes <root> --none` | Make the folder own no remote. |
| `owned-remotes <root> --default` | Go back to owning `origin`. |
| `approve <dir> [<dir>...]` | Approve the named projects' folders after you verify it's you once. |
| `unapprove <dir>` | Withdraw that approval. |
| `trust <dir>` | Show each folder's identity and approval. |
| `verify` | Check the database against its own history. |
| `placement-backfill` | Tell your other computers once which workspace each project was in, after you verify it's you. |
| `adopt-store [--same-machine]` | Use a database copied from another computer, after you verify it's you. |
| `log status` | Show whether this computer is in sync. |
| `log name <display name>` | Set the name that your other computers show for this one. |
| `log enable [--without-agents]` | Turn on syncing, or sync with your main computer. |

### `ck workspaces`

| Command | What it does |
|---|---|
| `list` | List workspaces. |
| `remove <workspace-id>` | Review and confirm removing a workspace, keeping its projects registered and all files in place. |
| `assign <project-id> <workspace-id>` | Put a project in a workspace (moving it if it is in another). |
| `root <workspace> <directory>` (also `set-root`) | Set and approve the workspace's folder after you verify it's you. |
| `clear-root <workspace>` | Remove the workspace's folder. |
| `approve <workspace>` | Approve the workspace's current folder after you verify it's you. |
| `unapprove <workspace>` | Withdraw approval without removing the folder. |

### `ck agents`

`<agent>` is a Fonso id or a live name, optionally `workspace/name`.

| Command | What it does |
|---|---|
| `create <name> --role <assistant\|workspace-head\|head\|hiree> --tag <text> [--project <id>] [--workspace <id>] [--supervisor <agent>]` | Create a Fonso. |
| `rename <agent> <new-name>` | Rename a Fonso. |
| `retire <agent> [<agent> …]` | Retire one or more Fonsos, permanently. |
| `tag <agent> <text>` | Change a Fonso's tag. |
| `labels <agent> <label>...` | Replace the Fonso's whole label set. |
| `labels <agent> --none` | Clear the Fonso's labels. |
| `list [--project <id>] [--workspace <id>]` | List Fonsos. |
| `show <agent>` | Show a live Fonso, or a retired or merged one. |
| `repair-workspaces [--yes]` | Preview fixes to Fonsos' stored workspaces; `--yes` applies them after you verify it's you. |
| `avatars --manifest <file> [--replace] [--yes]` | Preview avatars from a manifest file; `--yes` applies them after you verify it's you. |
| `where <agent> [--refresh]` | Show which computer holds the Fonso. |
| `take <agent>` | Take over a Fonso from a computer that was removed, after you verify it's you. |
| `move <agent> --to <machine>` | Move an idle Fonso to another named computer. |
| `moves` | List open moves and the last 32 finished ones. |
| `move-abort <cut_id>` | Cancel a move before it can no longer be stopped. |
| `lid-close-moves on\|off` | Allow or deny moves when this computer's lid closes. |

Every change also accepts `--request-key <key>`, which reuses an earlier
request's key so a retry is safe.

### `ck roles`

| Command | What it does |
|---|---|
| `read <role>` | Show which computer holds a role. |
| `take <role> --reason <text>` | Take a role for this computer, after you verify it's you. |

Role names are made of lowercase letters, digits, underscores and hyphens, in
parts separated by dots (for example `dreamer.global`).

### `ck packages`

| Command | What it does |
|---|---|
| `registry add <url> (--scope <@scope>... \| --default) --key-id <id> --public-key <64 hex>` | Trust a package registry for some scopes, or as the default. |
| `registry repin <url> --key-id <id> --public-key <64 hex> [--valid-from <RFC 3339 Z>]` | Pin a new registry key; earlier keys are kept. |
| `registry remove <url>` | Remove a registry and what it was used for. |
| `registry list` | List the registries you trust. |
| `seed <bundle file>` | Check and load starter content from a file, with no network. |
| `publisher trust <fingerprint> --agent <agent_id>` | Let a Fonso install a publisher's packages without asking each time. |
| `publish <package dir> --registry <url> --scope <scope>` | Sign and publish a package. |

Registry changes, publisher trust and publishing ask you to verify it's you.
`seed` sets no trust and asks nothing.

## Troubleshooting

Fonsos and Projects has no `ck doctor` checks of its own, so `ck doctor` lists
it among modules without checks. Its general checks still apply: that the
program is installed, and that the module is running and healthy.

### Check its health

```sh
ck health entorhinal
```

The status is `Ok`, `Degraded` or `Failing`. When something is wrong, one
sentence names the cause:

| Sentence | What to do |
|---|---|
| Waiting for the previous run to release the Fonsos and Projects store. | Wait. The module retries by itself. |
| The Fonsos and Projects store isn't open. | The database could not be opened. The health details name the reason. |
| This database comes from another computer. You can read it here, but nothing can be changed yet. | See "A database copied from another computer" below. |
| This computer isn't in sync with your main computer right now. | Check `ck projects log status` and the connection to your main computer. You still see everything as it was at the last sync. |
| A Fonso move between computers hit an error. | Run `ck agents moves` to see which move and why. |
| This computer can't reach the local message bus. | The module keeps retrying. Check the health of the local message bus. |
| Your main computer no longer knows where your Fonsos live. It needs a repair. | Your computers can't look up or change where a Fonso lives until your main computer is repaired. |
| Syncing with another main computer waits for your confirmation on this computer. | Confirm or cancel it in Alfonso, or run `ck hub join` / `ck hub join --cancel`. |
| Getting this computer's Fonsos and projects ready to sync. | Wait until it finishes. |

### Common refusals

When a command is refused, its message starts with a refusal code. The command
exits with 3 when refused, 2 when it couldn't reach the module or the outcome is
unknown, and 64 when the command itself was malformed.

| Code | What it means and what to do |
|---|---|
| `binding_unapproved` | The folder isn't approved. Run `ck projects trust <folder>`, then `ck projects approve <folder>`. |
| `root_not_bound` | A folder can't be approved yet. If `trust` shows `replaced` or `unbound`, run `ck projects rebind <folder>`, then approve it. |
| `store_from_another_machine` | See "A database copied from another computer" below. |
| `shared_list_not_reached` | None of the computers that the copied database was in sync with can be reached, so nothing was changed. Connect this computer with one of them or restore your backup. |
| `operator_presence_unavailable` | Verify it's you got no answer or couldn't be shown, so the change was refused. On Linux, the reason `operator_prompt_setup_required` means the polkit action is missing: run `ck setup`. Otherwise check that a polkit agent is running to show it. |
| `operator_declined` | Verify it's you was declined or timed out. Run the command again. |
| `operator_confirmation_busy` | Verify it's you is already open for another change. Answer it, then try again. |
| `operator_approval_stale` | Something changed while Verify it's you was open. Run the command again. |
| `operator_summary_too_long` | The text Verify it's you would show is too long. Shorten the name, tag or labels. |
| `agent_busy` | The Fonso isn't idle. The details list each busy session and why. End those sessions and try the move again. |
| `not_holder` | This computer doesn't hold the Fonso. Run `ck agents where <agent>` and start the move on the computer that holds it. |
| `unknown_member` | No computer has that name. Name it with `ck projects log name` on that computer. |
| `identity_log_disabled` | Syncing is off. Run `ck projects log enable`. |
| `join_requires_empty_registry` | This computer already has its own projects, workspaces or Fonsos, so it can't get in sync by itself with a main computer that has some too. |
| `hub_not_ready` | The connection to your main computer isn't ready yet. Wait and try again. |

If a command reports an unknown outcome, it prints a retry command with the
same `--request-key`. Running it is safe: a change that already happened
returns its earlier reply without asking again.

### A database copied from another computer

If you restore the database from another computer, Fonsos and Projects still
answers questions, but it refuses every change and pauses syncing, moves and
package updates. To use the database here:

```sh
ck projects adopt-store
```

If syncing was on, the command checks that it can reach one of the computers
the database was in sync with before it asks you to verify it's you, and checks
again after you confirm. If it can't, it refuses without changing the database;
connect this computer with one of them or restore your backup before trying
again.

After you confirm, adoption clears what belonged to the other computer: folder
bindings and approvals, permissions, moves, sessions and package state. If
syncing was off, your projects and folder paths stay; bind and approve the
folders again. If syncing was on, run `ck projects log enable` to sync this
computer again, then `ck projects attach` and approve each folder.

If you deliberately adopted a new machine identity on the same hardware, run
`ck projects adopt-store --same-machine` instead. It also asks you to verify
it's you, but only records the new identity and clears nothing.
