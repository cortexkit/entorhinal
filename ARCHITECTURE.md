# Architecture

A Fonso is your long-lived AI partner.

entorhinal is CortexKit's registry of projects and Fonsos. Other modules ask it "which project is this directory?", "who is this Fonso, and which machine holds it?" and "which session belongs to which Fonso?". It runs as one process per machine, `ck-entorhinal`, supervised by the subc daemon, with one SQLite store. Several machines that belong to one operator keep the shared part of that store in step through a signed, sealed log on the operator's NATS hub.

It owns:

- **Projects and checkouts:** durable project ids (`pj-…`), the folders (roots) each project has on this machine, which physical checkout a root is, and whether the operator approved it.
- **Workspaces:** named groups of projects. Fonso names are unique within a workspace.
- **Fonso identity:** names, roles, tags, labels, avatars and placement. Fonso identity moved here from prefrontal-core in a one-time import; core keeps a read replica fed from entorhinal.
- **Residence:** which machine holds each Fonso or role, watched from the hub's `KV_residence` bucket. Fonso claims are durable; roles are renewable leases. An idle Fonso moves only with its data.
- **Sessions:** which Fonso each host session belongs to, which runner hosts it, when it ended, and its live state from prefrontal's session-liveness bus bucket.
- **Fonso tools and consent:** assistants can create workspaces and register projects with consent cards, standing grants for project registration and an audit. Prefrontal handles the head's hire list and proposals. After the person approves, hire creation uses `agent.create` and retirements use the operator's retirement path.
- **Packages:** the CortexKit catalog (local registries and verified archives, Fonso pins, project packs, and shared computer-wide role and plugin pins) and publishing.
- **The user profile:** the operator's name, form of address and expertise, shared to every machine.

## Who talks to it

All traffic goes through daemon routes; entorhinal opens no network ports. The only network traffic it starts itself is HTTPS to package registries.

- **prefrontal (the executive)** attaches worker containers, relays Fonso identity changes, reads `agent.changes` into its replica, registers and ends sessions as the `agent-orchestrator/v1` provider, and writes the session-liveness bus bucket entorhinal watches.
- **Any module** reads project and Fonso identity. Magic Context keys memories on project ids and reads `context.*`; Plexus reads role claims; the apps read fleet identity and locations through Callosum.
- **The NATS hub** hosts `HUB_IDLOG` and `KV_residence`. Envelopes are signed using the vault and sealed under the fleet epoch key. Readers verify records before applying them locally.
- **engram** carries move data through its session door (`session-door`: `cut.*`), separate from move coordination on the hub.
- **Cingulate** shows consent cards on the operator's phone, reads and revokes standing grants through `permissions/v1`, and sends durable revokes on the account bus.
- **The daemon** shows operator presence prompts (`operator.confirm`), and its `supervisor.list` and `catalog.list` tell entorhinal which modules take part in moves and consume packages.
- **agent-data participants** (any module declaring `agent-data/v1`) hold per-Fonso data and take part in moves. entorhinal is one of them, for package files and session bindings.
- **Catalog consumers** (modules declaring `ck-catalog-consumer-<kind>/v1`) check and prefetch packages before an install.
- **The claustrum vault** signs package publications; entorhinal never holds a signing key. Entorhinal declares the `opaque:cortexkit-github` `installation_token` grant in its manifest, so GitHub clones mint short-lived tokens without a hand-made grant.

## Terms

- **Project id:** `pj-` plus 16 hex digits, minted once at registration and stored, so it never changes when a folder moves, the repository is re-cloned or history is rewritten. Ordinary registration hashes the name and roots; a phone's folderless creation uses a random ID unless the caller supplies one. An unregistered folder answers an implicit id, `pj-implicit1-…`, derived from its path.
- **Root:** one folder of a project on this machine. **Root key:** the machine-neutral name of a root, normally its owned `origin` remote (`owner/repo`); other machines match their checkout to the project through it. **Binding:** which physical checkout a root is, recorded by a random token in `.git/cortexkit-root-incarnation`. **Approval:** the operator's trust in one binding, keyed by its registration epoch, so a replaced checkout at the same path is not approved.
- **Workspace head, head, hiree:** a workspace head leads a workspace and stores it. A head leads one project; a hiree works under a head. Heads and hirees store no workspace: theirs is their project's.
- **Journal:** the append-only `registry_journal` table. Every change to a derived table is a journal row, and `verify` and `rebuild` replay the journal to reproduce those tables. **Generation:** the journal's highest sequence number. **Incarnation:** a random id per process; a cursor or token from another incarnation is not resumable.
- **Shared entry:** the after-image of the shared tables a write changed, appended to the identity log. **Identity log:** the append-only log of shared entries, one per operator account. Sharing is off by default; a machine can bootstrap an empty hub or install an existing hub registry.
- **Claim:** a verified record of which machine holds a Fonso or a role, served from a local watch. The hub keys are `residence.<agent>` and `role.<name>`. The served `epoch` is the claim generation, not the encryption epoch or the KV revision. Generation 0 means unclaimed.
- **Move and cut:** a move transfers a Fonso's claim and data from one machine to another. Its data travels as a cut: a sealed set of streams in engram's session door.
- **Session binding:** a Fonso's session reference (`ref_kind`, `ref`) mapped to the host session (`harness`, `session_id`) and the runner that hosts it.
- **Pin:** an exact package version recorded for a Fonso. **Catalog generation:** one machine-local set of a Fonso's installed packages, prepared, then activated. Not the same as the journal generation.

## Code map

| Crate | Role |
|---|---|
| `crates/entorhinal-catalog` | Pure package-catalog verification: canonical JSON, archive reading, signature and key-chain checks, status records, versions and the deterministic resolver. No store, no I/O, no async. |
| `crates/entorhinal-core` | The store and every domain rule: projects, roots, workspaces, Fonsos, sessions, moves, consent, catalog state, the user profile, the journal, shared entries and applying remote ones. Synchronous; knows nothing about subc. |
| `crates/entorhinal-module` | The `ck-entorhinal` binary: the supervised module (manifest, route admission, dispatch, health, background tasks, every client of another module) and the `ck projects`, `ck workspaces`, `ck agents`, `ck roles` and `ck packages` commands. |

The binary picks its role from its own name: run as `ck-projects`, `ck-workspaces`, `ck-agents`, `ck-roles` or `ck-packages` (links the placement step creates from the `cli_faces` list `ck-entorhinal --manifest` prints), it is a command-line client that connects to the daemon. Run as itself with no arguments or only `--subc <file>`, it is the module.

`STRUCTURE.md` has the file map and where to add new code.

## What the module declares

- **Capabilities:** `project-identity/v1` and `agent-identity/v1` (modules that need identity declare these `required`), `bind-no-project/v1`, `permissions/v1`, `grant-revoke/v1`, `tool-provider/v1`, `agent-data/v1`, tool-provider call modes, and `doctor/v1`. It requires nothing: a `requires` entry on engram would make the daemon refuse every route here, reads included, while engram is down.
- **Offline diagnostics:** `ck-entorhinal doctor manifest`, `check --json [--full]`, and `fix <id> --digest <digest> [--full]` run before the binary uses its own name to select a command group and without contacting the daemon. Checks use an immutable snapshot, journal verification replays only in memory, and fixes are manual. See [Doctor](docs/module-surface.md#doctor).
- **Surfaces:** the management surface of module `entorhinal` (every operation in `docs/module-surface.md`), the tool-provider role (Fonso tools), and the `agent-data` internal service (its own move participant).
- **Watches:** `agent.fleet_identity_watch`, `agent.where_watch`, `agent.sessions_watch` and `catalog.status_watch` are delivered as watches. One route holds at most 16, and at most 64 are open across all callers.

## State

One SQLite store in the folder the daemon's storage descriptor names, opened behind a single-writer lease. Migrations (`MIGRATIONS` in `crates/entorhinal-core/src/lib.rs`) run at open, and a binary refuses a store whose schema is newer than its own. The store's state falls into three tiers:

1. **Shared, journal-derived:** workspaces and documents, projects and placement, root keys, package pins, user profile and expertise, Fonsos and their names, and machine identities and names. Their shared changes go to the hub log when sharing is enabled. The table list is in `shared_entry.rs`.
2. **Machine-local, journal-derived:** roots, bindings, approvals, owned remotes, workspace members and workspace roots. They are journaled so `verify` holds, but never sent: paths and authority belong to one machine. `DERIVED_TABLES` in `mutations.rs` lists every journal-derived table. Workspace root approvals and plain project folder bindings record the canonical path, local file ID and, when available, the volume UUID (from macOS volume attributes or Linux's block-device UUID links). After startup confirms the store's machine of origin, background maintenance journals a UUID backfill only after an exact file ID match, or refreshes a changed device number only if the stored path, UUID and inode all match. Reads use the same matching rule without writing and return the live file ID unchanged. A store identified as coming from another machine requires an exact file ID match until the operator adopts it. When Git is initialized in the same bound folder, reads keep its binding and existing approval as long as there is no other checkout's token. Local maintenance installs the binding's existing token in Git's common directory and journals the conversion without changing the epoch or approval. A foreign store never makes this conversion.
3. **Machine-local, outside the journal:** session bindings and network history, the computer name last seen from Callosum, local role enrollment and generation floors, hub write attempts, move checkpoints and settings, consent requests, grants and audit, catalog registries, statuses, plans and generations, and the store's origin. The journal cannot rebuild them and nothing replicates them.

Package files live outside SQLite, in a content-addressed folder beside the store, and are re-verified on every read. At startup the module writes `engram-catalog.json` beside the store, telling engram's backup how to copy `store.db`.

**Replacement-computer restore.** `ck-entorhinal restore --here` reads a SQLite snapshot without taking the writer lease. Offline placement verifies the handoff, rechecks what would be lost under that lease, and adopts and verifies a staging copy before swapping files. Undo keeps the replaced state under `taken-back/` before moving the original files back. Joined restore leaves local files alone: Direct, unscoped management calls verify the active restore run with the CortexKit service (`restore.run`) and check the confirmed plan before taking over Fonsos. Run-based calls refuse with `run_unknown` if the service cannot be reached, does not support `restore.run`, or reports a different run, step, or plan; they never fall back to manual mode.

## How a request runs

**Startup.** The daemon starts the module with `--subc <connection file>`. In HELLO_ACK it supplies the storage descriptor and this machine's id. The module opens the store, retrying while an exiting predecessor still holds the lease, checks that the store was made on this machine (rule 7 under "Rules that bite"), and starts its background tasks. While storage is not ready, requests that need it refuse `store_unavailable`; a store still sharing the old way reports `legacy_sharing_unsupported` instead.

**Admission.** Every route's principal, scope stamp and flow come from the daemon at bind, never from the request. A federated scope with a parent state other than `linked` refuses the bind with `scope_parent_not_linked`; a federated scope without a parent state can bind. Each operation then passes its own rules in `ProjectsHandler::admit_with` (`main.rs`):

| Operation | Admitted from |
|---|---|
| Identity, project, session, location and context reads | any principal |
| `project.get_domain`, `project.kinds` | Any principal; use local reads only |
| `project.preview_kind_seed`, `project.seed_kinds` | Direct only; preview is read-only, seed always asks for one operator confirmation when there is work |
| `project.set_domain` | Direct with operator confirmation, including trusted Alfonso Desktop, or `reserved:prefrontal`. A paired phone can also set or clear, with confirmation on the phone. |
| `project.set_pack`, `project.clear_pack` | Direct with operator confirmation, or paired phone with confirmation on the phone. |
| `attach_root`, `approve_root`, `approve_project`, `approve_projects`, `approve_workspace_root` | `Direct` with operator confirmation (trusted local Alfonso Desktop can skip the prompt), or an unclaimed paired Alfonso Desktop or phone with presence on the asking device. The target checks and records its own folder approval. |
| `register`, `project.register_many`, `set_workspace_root` | Confirmed `Direct`, except that clearing a workspace root needs no local confirmation. Also admitted from paired Alfonso Desktop, with confirmation on the asking computer. A paired phone may use `register` only for a new project without folders, with confirmation on the phone. |
| `create_workspace` | Confirmed local `Direct`, unclaimed paired Alfonso Desktop or paired phone, with confirmation on the asking device. |
| `catalog.review_prepare`, `catalog.review_apply`, `catalog.review_apply_checked` | Unscoped `Direct` or unclaimed paired Alfonso Desktop or phone. A phone applies only with `catalog.review_apply_checked`, which always prompts on the asking device for a new approval. Removals use `catalog.review_apply` on a computer. `approve_here` always prompts and records approval for exact releases on the target only. |
| `assign_workspace` | `Direct`, the local `reserved:prefrontal` relay, or paired Alfonso Desktop. Direct confirms when moving live name claims or clearing an existing placement; paired Alfonso Desktop confirms on the asking computer, including otherwise prompt-free assignments. |
| `unapprove_root`, `unapprove_project`, `unapprove_workspace_root` | `Direct`, without a prompt |
| Other project and workspace writes, including `attach_derived_parent` | Generally `Direct` (the `ck` commands) or `reserved:prefrontal`; see [the module surface](docs/module-surface.md#projects) for exceptions |
| Fonso identity writes | `reserved:prefrontal`, or `Direct` where admitted. Trusted Alfonso Desktop skips the prompt for `agent.create`, `agent.rename`, `agent.update_tag`, `agent.set_labels` and `agent.set_avatar`; `ck` and Fonso shells still prompt, as does retirement from any `Direct` route. |
| `agent.set_github_identity` | `reserved:prefrontal`, or `reserved:claustrum` to bind a GitHub App on a live Fonso or update the binding for the same app ID. |
| Operator-only writes (enabling sharing, store adoption, splitting a root, registry and publisher trust, publishing, seeding, role takes) | `Direct`, most after a presence prompt |
| `agent.move` | `Direct` or paired Alfonso Desktop or phone after confirmation on the asking device; the `agent-orchestrator/v1` provider without another prompt; or `reserved:engram` for an enabled lid-close move. Paired routes require `reserved:callosum` and a daemon-stamped federated device scope. |
| `agent.move_abort` | `Direct`, orchestrator, or paired Alfonso Desktop or phone. New paired-device aborts confirm on the asking device. Only `Direct` can retry a stuck abort. |
| `agent.archive`, `agent.archive_cancel` | `Direct`, orchestrator, or paired Alfonso Desktop; a new paired-desktop request confirms on the asking computer. |
| `add_root` | Confirmed `Direct`; paired Alfonso Desktop with confirmation on the asking computer |
| `remove_root` | `Direct` or `reserved:prefrontal` without a prompt; paired Alfonso Desktop with confirmation on the asking computer |
| `agent.move_status`, `agent.moves`, `agent.archive_targets` | Open to reads, with paired Alfonso Desktop and phone audiences. |
| `enumerate`, `agent.archive_status`, `agent.archive_watch` | Open to reads, including paired Alfonso Desktop. |
| `agent.register_session` | the provider of `agent-orchestrator/v1` or `agent-host/v1`, resolved from the daemon per route and cached |
| `agent.end_session`, `agent.set_session_network`, `agent.set_data_refs` | the provider of `agent-orchestrator/v1` |
| `user.get` | `reserved:prefrontal`, `reserved:callosum` or `Direct` |
| `user.set` | `reserved:prefrontal`, `reserved:callosum`, or `Direct`; trusted Alfonso Desktop skips the prompt, while `ck` and Fonso shells still prompt |
| `permissions.list`, `permissions.revoke` | `Direct` or `reserved:cingulate` |
| `agent.audit_list` | `Direct` or `reserved:callosum` |
| `catalog.read_blob` | a module that declares a catalog consumer capability |
| `catalog.agent_generation`, `catalog.ack_activation` | `reserved:prefrontal` |
| Fonso tools | the Fonso the route's scope stamp attests, with that Fonso's role |

A route opened under a flow's scope refuses every write (`flow_scope_not_admitted`). These checks keep modules from changing the registry by mistake. They are not a security boundary against the operator's own processes, which can connect as `Direct` or open the store file.

**A query** runs on the read-only connection, which sees one committed snapshot. It never waits for the writer, a participant or a prompt. `agent.archive_targets` can make a bounded engram read for optional protection advice, after releasing its database handle.

**A local write** is one SQLite transaction on the writer: it appends the journal row and updates the derived tables. The reply is stored with the request key, so a retry with the same key returns the same bytes.

**A shared write** (sharing enabled) goes through `shared_write.rs`. The writer records the attempt and appends at the expected hub head. It applies only after the append is confirmed directly or settled from the log.

**An operator-confirmed write** is validated against a read snapshot first, so a write that would fail never prompts. The module asks the daemon to confirm with no lock held, and the write path validates again, refusing `operator_approval_stale` if the change differs from what was approved. For the named folder operations and routine Fonso and profile edits above, the daemon can confirm without a prompt on a route it opened for a trusted Alfonso Desktop build. Other confirmations still prompt. One confirmation can be outstanding at a time.

**A Fonso tool call** (`tool_writes.rs`) gets its caller identity from the daemon's scope stamp (the Fonso id and role the daemon attests for the route), not the tool arguments. The write is validated, then authorized by a standing grant or a consent card answered on the phone through Cingulate. It is then validated again and committed with its audit row.

**Session registration** binds a session reference to a host session for one Fonso. Registering an existing session again under a new reference, harness or runner updates the same row in place. A watch of prefrontal's session-liveness bucket updates an in-memory mirror; observed deletes from an authoritative mirror queue binding end stamps for a background task.

**A move** is admitted in one transaction that records a checkpoint only if no new session started. On the source, the move driver has every participant freeze and export the Fonso's data, seals the cut in engram's session door, and publishes the move. The receiver sees the move on the hub watch and stages the cut through its participants. The source hands residence to the receiver, which then activates the staged data. Only after activation does the source release its copy. Each step is recorded before the next, is idempotent and survives a restart. `docs/agent-move-contract.md` defines every step and refusal.

**A hub join** starts when a new hub already has a different first identity-log entry. A common first entry followed by a mismatch is instead a fenced log breach. While a join awaits review, the tail does not install or seed the selected hub, and reads still use the old registry. The report replays the selected fleet into a separate leased store and compares the result with the local registry. The first log entry identifies the fleet even if its hub moves. Scoped preview keys never replace the old keys before confirmation.

After presence confirmation and a fresh digest check, the join saves its plan before it adopts the selected fleet’s keys or resets the old log. Only the joining computer’s own Fonsos travel: the review splits live Fonsos by the old fleet’s last verified residence in the claim cache (the `agent.where` view), carrying those this computer holds and listing the rest as staying in the old fleet; an unknown residence refuses the review, and the split is part of the report digest. A live Fonso this computer archived refuses the review and the apply (`join_archived_agents_present`), again at checkpoint 0 of a saved join, and a planned claim on a Fonso archived in the selected fleet refuses them too (`join_agent_archived_in_fleet`): it must be restored before joining, because an ordinary claim over an archive record makes the archive unrestorable. That cache stays authoritative while the old hub is out of reach because a residence naming this computer changes only through this computer, and no move or archive can be open during a join. A Fonso id the selected fleet already knows is a returning Fonso, reconciled with the fleet’s row. Before adoption the join checks that the vault holds keys through the selected fleet’s current committed epoch. It replays the selected log, previews each saved record against the caught-up registry (renaming a newly taken name, or stopping on any other refusal) before publishing it as a shared write, restores local roots through a local journal row, and claims residence for the carried live Fonsos, following an existing record for a returning Fonso but never an archive record. `pending_join` checkpoints let startup resume without rebuilding the plan; at checkpoint 0 the operator can still withdraw the join with `hub.join_cancel`. The machine-local result records id changes for consumers of `hub.join_status`. Startup deletes leftover `hub-join-*` preview copies from the store folder.

**A package install** is two tool calls. `catalog_prepare` resolves, fetches and verifies the closure and asks each consumer module to check it, building a stored plan. `catalog_install` then shows the consent card and writes the pins, the catalog generation and any publisher grant in one transaction. Core activates the generation with `catalog.ack_activation`.

## Background tasks

All start after HELLO_ACK. Each holds the store weakly and takes a handle only for one blocking job, so none keeps the database open across a network wait.

- **Root maintenance** (`root_maintenance.rs`): probes registered folders after health and reads can use the installed store. It reads folders outside the transaction and revalidates the stored registration or approval before journaling changes. Project replies include each root's binding and approval state. A previously unbound root may appear unbound until maintenance binds it shortly after startup; binding alone never grants approval. Unreadable folders stay unbound or unverifiable.
- **Hub log and KV**: tail `HUB_IDLOG` and watch `KV_residence`. Reconnects re-establish the streams and reconcile the local view before serving fresh claims. The only periodic hub requests during healthy idle operation are renewals for held role leases, each a CAS preceded by a fleet epoch read.
- **Hub setup and recovery** (`catch_up.rs`): resumes a confirmed join or saved bootstrap plan, joins an existing hub from an empty registry, or starts the installed log tail.
- **Move driver** (`move_driver.rs`): watches for hub move records, drives local checkpoints and releases finished cuts.
- **Session liveness** (`liveness_bus.rs`): watches `prefrontal.session-liveness`, replays its rows and reconciliation marker, and clears and retries the mirror after an outage.
- **Session upkeep** (`session_upkeep.rs`): writes end times from observed authoritative bucket deletes and prunes delegated bindings that ended more than 365 days ago. Head bindings do not expire.
- **Catalog status poll** (`catalog_poll.rs`): refreshes signed package statuses and publisher key revocations for installed scopes, at startup and then hourly at a stored random offset, backing off up to 6 h after failures. Live flows requiring capabilities also refresh every ten minutes, retry failures after one minute (doubling to ten), and become stale after fifteen minutes without confirmation.
- **Starter bundle seed** (`catalog_seed.rs`): seeds the content store once if a starter bundle is present and the store is empty.
- **Member name sync** (`member.rs`): every 60 seconds, reads this computer's `account_name` from Callosum and publishes it as the shared member name when it differs from the last one seen. An operator's `member.set_name` stays until Callosum's name changes again. The last name seen is machine-local and commits in the same transaction as the name it goes with.
- **Bus change publisher** (`bus_changes.rs`): keeps revision markers in the account-local `entorhinal.changes` KV bucket current after journal commits, hub join transitions, catalog status and install-generation changes, and changes to the cached fleet epoch view; retries bus outages without delaying reads.
- **Grant revoke reader** (`grant_revokes.rs`): drains the account bus durable `m_entorhinal_revokes`, applies revokes on the local permissions writer, and acknowledges only after publishing confirmation. Until the first drain completes, a registration covered by a standing grant waits up to two seconds and then uses a consent card. Reads and health do not wait for the drain, and later bus outages do not suspend grants.

## Rules that bite

1. **Reads never block the writer.** Reads use their own connection and never wait for the writer lock, a participant or a prompt. Health reads only atomic counters, so the daemon's health check answers even when a write is stuck.
2. **Never hold the database across a network call, or on an async worker thread.** Database work that may wait for the writer runs on the blocking pool with a deadline shorter than the caller's timeout. Holding a store handle across an engram call kept SQLite files open on Windows, and running writes on async threads once starved every reader and the health check until the daemon restarted the module.
3. **The journal is the truth for derived tables.** Anything `rebuild` would reproduce is written through a journal row carrying the exact values. Even a machine-local change that clears derived state is recorded as a journal op (`store.adopt`), so the journal alone still reproduces every derived table.
4. **Paths and authority never travel.** Only the shared tables go to the identity log. Root paths, approvals, standing grants and catalog trust stay on their machine, and nothing received from another machine authorizes a write here.
5. **Core decodes strictly.** prefrontal refuses an unknown identity op in `agent.changes` and an unknown `via` on `resolve`. Before entorhinal emits a new value core reads, core must already accept it, tested against a sample entorhinal publishes under `test-vectors/`. Release 0.1.28 broke every worker launch by emitting `via: "worktree"` too early.
6. **`Direct` is not the operator.** Every local process connects as `Direct`, Fonso shells included. Operator-confirmed writes need a presence prompt unless the daemon opened the route for trusted Alfonso Desktop and the operation permits confirmation without a prompt. When a prompt is needed but the computer can't show one (for example Linux without the polkit action `ck setup` installs), the write refuses with `operator_presence_unavailable`.
7. **A store from another machine is read-only.** The store records the daemon's machine id at first start. A store restored onto a different machine refuses every write (`store_from_another_machine`) and starts no background task acting as this machine until the operator adopts it with `ck projects adopt-store`.
8. **Identity is not residence.** The identity log does not grant residence. Fonso residence comes from its verified claim; role possession also needs a live lease notice. With sharing `disabled`, every live Fonso reads as unclaimed at epoch 0.

A replacement notice from Connected Devices overrides local Fonso and role residence, even before Connected Devices answers after a restart. `computer_replacement.rs` persists that machine-local fence; `replacement_watch.rs` applies the notices. When a replacement notice keeps this computer as new (`state: "kept"`), its old Fonsos are released through the journal while local projects and approvals are preserved.
9. **Session liveness is volatile.** It lives in memory and trusts only a live bucket watch with a finished initial replay and a valid `_reconciled` marker. Until all three hold, session keys answer `unknown`. Moves treat `unknown` as busy. Only an observed DEL in an authoritative mirror may queue an end stamp, never absence alone.
10. **Absent is not zero.** Fields such as `lastErrorAt`, a workspace root or a session's `runner` are left out when unknown. A reader must not treat a missing value as 0 or "none".
11. **Two reply shapes.** Module routes wrap success as `{"result": …}`. Tool routes answer bare `tool-provider/v1` bodies.
12. **A migration is one-way.** A binary refuses a newer store, so a release that migrates is placed with a store snapshot and rolled back by restoring it. A migration that has never shipped may be amended in place instead of adding a new one.

## Health

The module reports `Ok`; `Degraded` while it waits for a predecessor's lease, when the store is from another machine, when the identity log is stalled or failing, after move errors or a move task panic, when explicit connections to the local account bus have failed for at least 60 seconds (`bus_unreachable`), while waiting for hub join confirmation (`hub_join_pending`), while seeding a new hub, when the hub's location records were reset, when hub residence catch-up has stayed unready for at least 60 seconds (`hub_not_ready`), or when starter packages failed to install automatically (`defaultInstallFailures`); and `Failing` while the store is not open. Its metrics cover the generation, query counts and latency, `readyAfterMs`, liveness counters, identity-log state and progress, hub watches and leases, open moves, catalog polling, open watches and pending cut releases.

A degraded or failing report uses `summary` to name the cause in one plain-language sentence; an `Ok` report has no summary.
While a hub join waits for review, the `hubJoinWait` health metric names the blocking step and its code. The module logs each change of that reason once.
When the hub log cannot verify a writer (`writer_unknown`), the degraded summary names the computer if its name is known, without substituting a machine ID.

The first explicit local-bus connection failure sets `busUnreachableSinceMs` (Unix milliseconds). Any successful local-bus connection clears it. Deliberate closes and failures internal to the bus SDK's automatic reconnect loop do not count. The federated hub link has separate health fields.

## Further reading

- [Data model](docs/data-model.md): tables, journal, migrations.
- [Module surface](docs/module-surface.md): every operation, its admission and reply.
- Contracts: [hub log](docs/hub-log-contract.md), [Fonso moves](docs/agent-move-contract.md), [consent](docs/consent-contract.md), [session liveness](docs/session-liveness-contract.md), [memory context](docs/memory-context.md), [catalog](docs/catalog.md).
- Guides: [projects and roots](docs/projects-and-roots.md), [Fonsos](docs/agents.md), [sharing between machines](docs/sharing.md), [moving Fonsos](docs/moves.md).
- `test-vectors/`: byte-exact sample replies other modules pin.
