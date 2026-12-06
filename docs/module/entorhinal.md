# Agents and Projects

Agents and Projects keeps the list of your projects, workspaces and agents on
each of your computers. It knows which project a folder belongs to, which
folders you have approved for agents to work in, and which computer each agent
lives on. When you share through your hub, it keeps that list the same on all
your computers, and it moves an agent from one computer to another when you ask.
It also keeps the packages your agents install. Its module id is `entorhinal`.

## What it does

For you, it:

- Gives every project a lasting id, so the project keeps its identity when you
  move, rename or clone its folder again.
- Records which folders belong to each project, and whether you approved them
  for agents to work in on this computer.
- Groups projects into workspaces.
- Keeps each agent's name, role, tag, labels and avatar.
- Tracks which computer holds each agent, moves an idle agent to another of your
  computers, and archives and restores agents.
- Shares projects, workspaces, agents and computer names between your computers
  through your hub, signed and encrypted.
- Gives agents tools to create workspaces, projects and hires, with your
  consent.
- Keeps the package catalog on this computer: the registries you trust, the
  verified package files, and the packages each agent has installed.
- Keeps your profile (your name, how you like to be addressed, and your
  expertise) and shares it with your other computers.

Other modules rely on it:

- **Agent Coordination** starts and ends agent sessions, keeps a copy of agent
  identity, attaches worker folders to projects, and activates the packages an
  agent installs.
- **Context and Memory Manager** keys project memories on project ids, reads
  project context, and finds chats that belonged to agents that were retired or
  merged.
- **Model Runner**, **Chat Views** and **Automations** keep data for each agent.
  That data travels with the agent when it moves or is archived.
- **Third-Party Harnesses** register their sessions, so each session is linked
  to its agent.
- **Connected Devices** lets your apps see your agents and where they are, read
  and change your profile, and read the record of agent tool actions.
- **Approvals** shows the confirmation cards for agent tool actions and package
  installs on your phone, and lists and revokes standing permissions.
- **Credential Vault** signs the packages you publish and holds the keys used
  when this computer joins another hub.
- **Backup and Restore** carries an agent's data during moves and archives, and
  backs up the Agents and Projects database.
- **Service Connections** reads which computer holds a role, and which git
  remotes each project folder owns.

## How to use it

Every command talks to the module through the CortexKit daemon. Folders can be
relative paths. Many changes show a confirmation prompt first; see
[Security](#security).

### Register a project folder and approve it

```sh
ck projects register my-app ~/src/my-app
```

Confirm the prompt. The project gets its id. If the folder is a Git checkout,
it is approved for agents on this computer at the same time. A folder that
can't be bound (for example, one that isn't a Git checkout) is still
registered, but left unapproved, and the reply says why.

To approve a project's folders later, or several projects at once:

```sh
ck projects approve ~/src/my-app
ck projects approve ~/src/my-app ~/src/another-app
```

Check the result with `ck projects trust ~/src/my-app`: every folder should show
`bound` and `approved`. To withdraw approval, run
`ck projects unapprove ~/src/my-app`. Withdrawing doesn't ask for confirmation.

To add another folder to a project, run
`ck projects add-root <project-id> ~/src/my-app-docs`.

### Add a folder to a workspace

A workspace groups projects. It can also have one folder of its own:

```sh
ck workspaces list
ck workspaces root <workspace-id> ~/src
ck workspaces assign <project-id> <workspace-id>
```

`root` sets the workspace's folder and approves it after you confirm. `assign`
puts a project in a workspace, and moves it if it was in another one. The
workspace folder and its approval stay on this computer.

### See which project a folder belongs to

```sh
ck projects resolve ~/src/my-app
```

The reply names the project id, its name and its workspace. A folder that isn't
inside any registered project is marked `NOT REGISTERED`, and agents get no
permissions from it.

### List and rename agents

```sh
ck agents list
ck agents list --project <project-id>
ck agents show Ada
ck agents rename Ada Ada-2
```

You can name an agent by its id or by its name (optionally `workspace/name`).
Every change to an agent shows a confirmation prompt first. To change an agent's
tag or labels, use `ck agents tag` and `ck agents labels`.

### See where an agent runs

```sh
ck agents where Ada
```

The answer says whether the location is known and which computer holds the
agent. This computer keeps agent locations up to date by watching your hub, so
the answer never waits for the network.

### Move an agent to another computer

Before you start:

- Sharing is on for both computers (see [Join another hub](#join-another-hub)).
- The other computer has a name. Name each computer on that computer with
  `ck projects log name "Studio"`.
- This computer holds the agent (`ck agents where` names it).
- The agent is idle: none of its sessions is running.

```sh
ck agents move Ada --to Studio
ck agents moves
```

Confirm the prompt. The move then runs in the background on both computers.
`ck agents moves` lists open moves and the last 32 finished ones. To cancel a
move before the agent starts arriving on the other computer, run
`ck agents move-abort <cut_id>` with the id that `ck agents moves` shows.
When the move is done, `ck agents where Ada` names the new computer.

### Archive and bring back an agent

Archiving keeps the agent's identity, but stores its data in an archive file
instead of on a computer. Restoring brings that archive back onto a computer.
Both wait until the agent is idle. There is no `ck agents` command for archiving
or restoring. Agent Coordination can start them, and a request made directly on
this computer needs your confirmation. An archive or restore can be cancelled
until the agent's location starts to change.

Retiring an agent is different: `ck agents retire Ada` is permanent, and a
retired agent can't be brought back.

### Install a package

Agents install packages for themselves with their package tools. Agents and
Projects finds the package and the packages it needs, checks their signatures,
and asks the modules that use them to check them too. You then get one
confirmation card on your phone through Approvals. You can approve once, deny,
or, when the card offers it, always trust that publisher for installs.

Packages come from the registries you trust on this computer:

```sh
ck packages registry list
ck packages registry add <url> --scope <@scope> --key-id <id> --public-key <64 hex>
```

Adding, changing or removing a registry needs your confirmation.

### Join another hub

Sharing is off until you turn it on. On your first computer:

```sh
ck projects log enable
ck projects log status
```

Confirm the prompt. A computer with no projects, workspaces or agents of its own
joins a hub that already has records, either by itself or at once when you run
`ck projects log enable`. Then give each shared project a folder on that
computer:

```sh
ck projects attach ~/src/my-app          # preview the matched project
ck projects attach ~/src/my-app --yes    # attach after confirmation
```

To join another hub, run `ck hub join <computer>` on the computer that gives up
its own hub, naming a computer of the group you join (its name or fingerprint).
When that hub already belongs to a different group of computers, Agents and
Projects prepares a review first. The review shows how projects and agents will
merge. Only the agents this computer holds, or has archived, come along; every
other agent stays with the old group. Nothing changes until you confirm the
review. Declining keeps your current records as they were. After you confirm,
and until any key changes, `ck hub join --cancel` stops the join and leaves your
records as they were.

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
- **Workspaces.** Agent names are unique within a workspace.
- **Agent roles.** An agent is an `assistant`, a `workspace-head`, a `head` (at
  most one per project) or a `hiree` working under a head.
- **Hiring by approval.** Heads can propose hires for their project. Prefrontal
  shows you an approval card and creates the hiree only after you approve.
- **Moves that carry the agent's data.** Each module that keeps data for the
  agent hands it over, and the agent only becomes active on the new computer
  once its data has arrived.
- **Lid-close moves.** Backup and Restore can move an idle agent off a computer
  when its lid closes, only if you turn this on for that computer with
  `ck agents lid-close-moves on`. It is off by default.
- **Roles.** Some jobs run on only one of your computers at a time.
  `ck roles read <role>` shows which computer holds a role, and `ck roles take`
  moves it to this one after you confirm.
- **Memory packs.** A project can record a memory pack, a package from a
  trusted publisher that gives Context and Memory Manager a memory profile for
  the project. It can also record a memory domain, a package-style name
  (`@scope/name`) passed on to Context and Memory Manager. Set them with
  `ck projects pack` and `ck projects domain`.
- **Workspace documents.** A workspace can carry a charter and a document,
  shown and changed with `ck workspaces document`.
- **Publishing packages.** `ck packages publish` signs a package with a key held
  by Credential Vault. Agents and Projects never holds the signing key.
- **The confirmation prompt.** The CortexKit daemon shows the prompt, and it
  differs by platform:
  - macOS: Touch ID, or your account password when Touch ID isn't available.
  - Windows: Windows Hello.
  - Linux: a polkit dialog that asks for your own password. `ck setup`
    installs the polkit action this needs, which takes an administrator.

  If the computer can't show a prompt, the change is refused with
  `operator_presence_unavailable`.
- **Protected folders on macOS.** A project folder under Desktop, Documents,
  Downloads or iCloud Drive needs Files & Folders access for Agents and Projects
  before it can read the folder's Git remotes.

## Security

### What it can reach

- It opens no network ports of its own. Other modules and the `ck` commands
  reach it only through the CortexKit daemon.
- The only network connections it makes itself are HTTPS requests to the
  package registries you added. It checks every request and redirect against
  the registry's address.
- It talks to your hub, Credential Vault, Backup and Restore and Approvals
  through the daemon.
- It reads each registered folder's Git metadata to identify the checkout and
  its remotes. It runs no other programs.
- When it binds a folder, it writes one small file,
  `cortexkit-root-incarnation`, inside that checkout's Git folder. This is how
  it notices that a checkout was replaced. It is never part of your tracked
  files.

### What it stores and where

- One database on this computer, in a folder the CortexKit daemon chooses. The
  folder and its files can be opened only by your user account.
- Package files are kept next to the database and checked again every time they
  are read.
- Folder paths, folder approvals, workspace folders, standing permissions, hire
  caps, package trust and move progress never leave this computer.

### What's shared between your computers

When sharing is on, these are shared through your hub: projects,
workspaces and their documents, which workspace each project is in, repository
keys (a name for each project folder
that is the same on every computer, such as `owner/repo` from its GitHub
remote), project memory packs, agents and their names,
computer names, the packages each agent has installed, and your profile. Each
record is signed and encrypted. Every computer checks a record before it uses
it. Nothing received from another computer can approve a folder or grant a
permission on this one.

When an agent moves or is archived, its data travels through Backup and
Restore, separately from the shared records.

### What asks for your confirmation

A confirmation prompt names the exact change. Only one prompt is open at a
time, and it gives up after about four and a half minutes. These ask first:

- registering a project, adding or attaching a folder, and approving folders;
- setting or approving a workspace folder;
- every change to an agent from `ck agents`, including moves, cancelling a
  move and the lid-close setting;
- turning on sharing, adopting a copied database, taking a role, and joining
  another hub;
- adding, changing or removing a package registry, trusting a publisher, and
  publishing a package;
- setting or clearing a project's memory pack, and setting or clearing its
  memory domain;
- changing your profile through a request made directly on this computer.

Withdrawing a folder approval or clearing a workspace folder doesn't ask.

Agent tool actions, such as creating a project or hiring an agent, show a card
on your phone through Approvals instead, unless a standing permission already
covers them.

### Known limits

- It trusts the CortexKit daemon to identify callers and to show the prompt. A
  compromised daemon could make it accept any change.
- Another program running as your user account can open the database or the
  checkout marker file directly. The checks guard against mistakes by other
  modules, not against your own account.
- The database must be on a local disk. Network shares are not supported.
- It can't tell when the daemon's machine id file was copied together with the
  database.
- Once sharing is on, there is no way to turn it off.
- A retired agent can't be brought back.

## Settings

Agents and Projects has no settings file. You change its behaviour with
commands: `ck agents lid-close-moves`,
`ck projects owned-remotes`, `ck projects log name` and
`ck packages registry`.

## Commands

Every command accepts `--subc <path>` (the daemon connection file; the usual
one is found automatically) and `--json` (the raw reply instead of the formatted
text). `--help` explains a command without running it.

### `ck projects`

| Command | What it does |
|---|---|
| `list [workspace]` | List projects, optionally only those in one workspace. |
| `resolve <dir>` | Show which project a folder belongs to. |
| `register <name> <dir>` | Register a project and approve its folder after confirmation. |
| `domain <project-id> <@scope/name> \| --clear` | Set or clear the project's memory domain after confirmation. |
| `kind show <project-id>` | Show the project's recorded kind (memory domain). |
| `kind set <project-id> <domain>` | Set the project's kind after confirmation. |
| `kind clear <project-id>` | Clear the project's kind after confirmation. |
| `kind list` | List kinds from signed defaults and installed project packs. |
| `kind seed <domain>` | Preview projects without a kind, then set them after one confirmation. |
| `pack show\|clear <project-id>` | Show or clear the project's recorded memory pack. |
| `pack set <project-id> <name[@version]>` | Check and set a memory pack after confirmation. |
| `pack seed` | Preview the memory packs to set for your projects, then set them after confirmation. |
| `remove <project>` | Remove a project. |
| `add-root <project> <dir>` | Add and approve another folder after confirmation. |
| `refresh-key <dir>` | Fill a folder's missing repository key, keeping its approval. |
| `attach <path> [--project ID] [--label L] [--yes]` | Preview which shared project a folder matches; `--yes` attaches it after confirmation. |
| `remove-root <project> <dir>` | Remove one folder from a project. |
| `move-root <dir> --to-new-project <name>` | Move a folder and its key into a new project. |
| `rebind <dir>` | Bind a replaced checkout again (approve it afterwards). |
| `owned-remotes <root> <name>...` | Make the folder own exactly these Git remotes. |
| `owned-remotes <root> --none` | Make the folder own no remote. |
| `owned-remotes <root> --default` | Go back to owning `origin`. |
| `approve <dir> [<dir>...]` | Approve the named projects' folders with one confirmation. |
| `unapprove <dir>` | Withdraw that approval. |
| `trust <dir>` | Show each folder's identity and approval. |
| `verify` | Check the database against its own history. |
| `placement-backfill` | Share placement history once, after confirmation. |
| `adopt-store [--same-machine]` | Use a database copied from another computer, after confirmation. |
| `log status` | Show this computer's sharing state. |
| `log name <display name>` | Set this computer's shared name. |
| `log enable [--without-agents]` | Turn on sharing, or join the shared records on your hub. |

### `ck workspaces`

| Command | What it does |
|---|---|
| `list` | List workspaces. |
| `assign <project-id> <workspace-id>` | Put a project in a workspace (moving it if it is in another). |
| `root <workspace> <directory>` (also `set-root`) | Set and approve the workspace's folder after confirmation. |
| `clear-root <workspace>` | Remove the workspace's folder. |
| `approve <workspace>` | Approve the workspace's current folder after confirmation. |
| `unapprove <workspace>` | Withdraw approval without removing the folder. |
| `document show <workspace> [--revision N]` | Show an accepted workspace document. |
| `document set <workspace> [--charter-file PATH] [--document-file PATH] [--yes]` | Preview the changes; `--yes` accepts them after confirmation. |

### `ck agents`

`<agent>` is an agent id or a live name, optionally `workspace/name`.

| Command | What it does |
|---|---|
| `create <name> --role <assistant\|workspace-head\|head\|hiree> --tag <text> [--project <id>] [--workspace <id>] [--supervisor <agent>]` | Create an agent. |
| `rename <agent> <new-name>` | Rename an agent. |
| `retire <agent> [<agent> …]` | Retire one or more agents, permanently. |
| `tag <agent> <text>` | Change an agent's tag. |
| `labels <agent> <label>...` | Replace the agent's whole label set. |
| `labels <agent> --none` | Clear the agent's labels. |
| `list [--project <id>] [--workspace <id>]` | List agents. |
| `show <agent>` | Show a live agent, or a retired or merged one. |
| `repair-workspaces [--yes]` | Preview fixes to agents' stored workspaces; `--yes` applies them after confirmation. |
| `avatars --manifest <file> [--replace] [--yes]` | Preview avatars from a manifest file; `--yes` applies them after confirmation. |
| `where <agent> [--refresh]` | Show which computer holds the agent. |
| `take <agent>` | Take over an agent from a computer that was removed, after confirmation. |
| `move <agent> --to <machine>` | Move an idle agent to another named computer. |
| `moves` | List open moves and the last 32 finished ones. |
| `move-abort <cut_id>` | Cancel a move before it can no longer be stopped. |
| `lid-close-moves on\|off` | Allow or deny moves when this computer's lid closes. |

Every change also accepts `--request-key <key>`, which reuses an earlier
request's key so a retry is safe.

### `ck roles`

| Command | What it does |
|---|---|
| `read <role>` | Show which computer holds a role. |
| `take <role> --reason <text>` | Take a role for this computer, after confirmation. |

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
| `publisher trust <fingerprint> --agent <agent_id>` | Let an agent install a publisher's packages without asking each time. |
| `publish <package dir> --registry <url> --scope <scope>` | Sign and publish a package. |

Registry changes, publisher trust and publishing need your confirmation.
`seed` sets no trust and asks nothing.

## Troubleshooting

Agents and Projects has no `ck doctor` checks of its own, so `ck doctor` lists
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
| Waiting for the previous run to release the agents and projects store. | Wait. The module retries by itself. |
| The agents and projects store isn't open. | The database could not be opened. The health details name the reason. |
| This store was copied from another computer; run `ck projects adopt-store` to use it here. | See "A database copied from another computer" below. |
| Shared agent and project records aren't syncing with the hub. | Check `ck projects log status` and your hub connection. Reads keep working from the last records. |
| An agent move between computers hit an error. | Run `ck agents moves` to see which move and why. |
| This computer can't reach the local message bus. | The module keeps retrying. Check the health of the local message bus. |
| The hub's agent locations were reset; an operator needs to re-seed the hub. | Your hub lost its record of where agents live and needs to be filled again. |
| Copying shared records to a new hub. | Wait until copying finishes. |

### Common refusals

When a command is refused, its message starts with a refusal code. The command
exits with 3 when refused, 2 when it couldn't reach the module or the outcome is
unknown, and 64 when the command itself was malformed.

| Code | What it means and what to do |
|---|---|
| `binding_unapproved` | The folder isn't approved. Run `ck projects trust <folder>`, then `ck projects approve <folder>`. |
| `root_not_bound` | A folder can't be approved yet. If `trust` shows `replaced` or `unbound`, run `ck projects rebind <folder>`, then approve it. |
| `store_from_another_machine` | See "A database copied from another computer" below. |
| `operator_presence_unavailable` | This computer can't show the confirmation prompt, so the change was refused. On Linux, the reason `operator_prompt_setup_required` means the polkit action is missing: run `ck setup`. Otherwise check that a polkit agent is running. |
| `operator_declined` | The prompt was declined or timed out. Run the command again. |
| `operator_confirmation_busy` | Another prompt is already open. Answer it, then try again. |
| `operator_approval_stale` | Something changed while the prompt was open. Run the command again. |
| `operator_summary_too_long` | The prompt text would be too long. Shorten the name, tag or labels. |
| `agent_busy` | The agent isn't idle. The details list each busy session and why. End those sessions and try the move again. |
| `not_holder` | This computer doesn't hold the agent. Run `ck agents where <agent>` and start the move on the computer that holds it. |
| `unknown_member` | No computer has that name. Name it with `ck projects log name` on that computer. |
| `identity_log_disabled` | Sharing is off. Run `ck projects log enable`. |
| `join_requires_empty_registry` | This computer already has its own projects, workspaces or agents, so it can't join a hub that has records. |
| `hub_not_ready` | The hub connection isn't ready yet. Wait and try again. |

If a command reports an unknown outcome, it prints a retry command with the
same `--request-key`. Running it is safe: a change that already happened
returns its earlier reply without asking again.

### A database copied from another computer

If you restore the database from another computer, Agents and Projects still
answers questions, but it refuses every change and pauses sharing, moves and
package updates. To use the database here:

```sh
ck projects adopt-store
```

Confirm the prompt. This clears what belonged to the other computer: folder
bindings and approvals, permissions, moves, sessions and package state. If
sharing was off, your projects and folder paths stay; bind and approve the
folders again. If sharing was on, run `ck projects log enable` to join your
shared records again, then `ck projects attach` and approve each folder.

If you deliberately adopted a new machine identity on the same hardware, run
`ck projects adopt-store --same-machine` instead. It also asks for
confirmation, but only records the new identity and clears nothing.
