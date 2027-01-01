# Fonsos

A Fonso is your long-lived AI partner.

How to create, rename, retag, relabel and retire Fonsos,
apply owner-minted avatar manifests, and correct stored Fonso workspaces.
Fonso identity is shared between the
operator's machines when the identity log is enabled ([sharing.md](sharing.md));
which machine holds a Fonso is a separate claim, changed only by a move
([moves.md](moves.md)).

Alfonso Desktop can ask the holding computer to move or archive a Fonso, or
add or remove a project folder there. You confirm each change on the desktop
that asked. Archives are saved on the holding computer. From another computer,
you can save only with your account's backup keys; use the holder directly if
the file needs password protection.

## Before you start

- Fonso identity must have been imported from the executive. Until then every
  write refuses `authority_not_cut_over` before you are asked to verify it's you.
- Every write from `ck agents` lands only after you approve the exact change
  at Verify it's you, a step the daemon shows. The command prints
  `You may be asked to verify it's you; approve to continue` and waits up to
  five minutes. A write that would fail anyway is refused before this step.
- `<Fonso>` is a Fonso id (`agent_` followed by 8 or 16 hex digits) or a live
  name, optionally `workspace/name`.
- Exit codes: 0 success, 2 transport failure or unknown outcome, 3 refused
  (the message starts with the refusal code), 64 usage error.

### When the outcome is unknown

If the command times out, or the shared log could not confirm the write
(`engram_outcome_unknown`), it prints a retry command, quoted for your shell,
that carries the same `--request-key`. Running it is safe: a key that already
landed returns the stored reply without asking you to verify it's you again, and the key cannot
apply to a different Fonso or different arguments.

## Roles

| Role (`--role`) | Placement |
|---|---|
| `assistant` | No project or workspace. |
| `workspace-head` | One workspace (`--workspace`), optionally with a supervisor in that workspace. |
| `head` | One project (`--project`); at most one live head per project, optionally with a supervisor in the project's workspace. |
| `hiree` | One project (`--project`), optionally with `--supervisor <Fonso>`, which must be the project's live head. |

Names are compared after Unicode normalization (NFC), case folding and
trimming, and must be unique among live Fonsos in their namespace: the
assistant namespace for assistants, the workspace for the others. Invisible
and bidirectional control characters are refused. Labels: at most 16, each
1–32 characters after trimming, unique ignoring case.

## Create

```sh
ck agents create Ada --role head --tag "release work" --project <project-id>
```

New Fonsos are seeded with a random `creature.wild` version 6 genome. Creating
a Fonso does not change existing avatars.

Verify: `ck agents show Ada` or `ck agents list --project <project-id>`.

Reverse: `ck agents retire Ada`.

Prefrontal can also [hire with a catalog persona](catalog.md#hiring-with-a-catalog-persona).
That path approves the persona in the hire ask and installs it as part of the
create request. It does not change `ck agents create`.

## Supervisors

A project head or workspace head can report to a live workspace head in the
same workspace. Use `--supervisor <Fonso>` when creating the head. To change or
clear that link later, use [`agent.set_supervisor`](module-surface.md#fonsos).
A head cannot report to itself, and the links cannot form a cycle.

Reassign or clear a workspace head's live reports before retiring, merging or
archiving it. Moving a head to another computer keeps its links. To move a
project to another workspace, first clear its head's link to the old workspace.

## Rename, retag, relabel

```sh
ck agents rename Ada Ada-2
ck agents tag Ada-2 "docs and release"
ck agents labels Ada-2 docs release      # replaces the whole set
ck agents labels Ada-2 --none            # clears it
```

A summary that is too long for the Verify it's you dialog refuses
`operator_summary_too_long`; shorten the name, tag or labels.

Verify: `ck agents show Ada-2`. Reverse: run the command again with the old
value.

## Apply avatar genomes

The avatar owner's `avatar-export --mint-genomes` tool produces a JSON array:
each entry has exactly `agent_id`, `avatar_genome`, `avatar_type` and
`avatar_version`. Entorhinal uses the supplied genome unchanged.
`avatar_type` names the avatar type. Supported types are `creature.classic`
(2,048 hex characters) and the wild family, each a 16,384-byte genome
(32,768 hex characters): `creature.wild` (every version shares this layout),
`creature.wild-plus`, `creature.sprouts`, `creature.pixel-critters`,
`creature.knitted-toys`, `creature.small-robots`, `creature.drawn-heads`,
`creature.folded-paper` and `creature.abstract` (version 1).
The type and version belong to each entry, not to the whole file. Fresh writes
also require a version: `agent.set_avatar` and `agent.create` with an avatar
refuse `invalid_request`, naming the `version` field, when it is missing or
null. Rows recorded before versions existed still replay, and read back
without a `version`.

```sh
ck agents avatars --manifest avatars.json                 # preview, no writes
ck agents avatars --manifest avatars.json --yes           # seed Fonsos with no avatar
ck agents avatars --manifest avatars.json --replace       # preview replacements
ck agents avatars --manifest avatars.json --replace --yes # replace, verify it's you once
```

Seed-only is the default: the manifest gives an avatar only to Fonsos that lack
one. `--replace` also updates existing avatars. If the genome, type and version
already match, the row is skipped. A version change within the same type may
reuse the exact genome, but a type change must use a different genome. For
example, a longer `creature.wild` genome may use the old `creature.classic`
genome as a prefix. An all-skipped run succeeds without Verify it's you or a journal
entry.

The preview lists names, old and new types/versions, and skipped Fonsos. The
module validates the whole manifest before it asks you to verify it's you, refusing unknown fields,
non-arrays, empty arrays, duplicate ids, non-live Fonsos, unsupported types,
wrong genome lengths, and entries that disagree on type. It reports every domain
problem together, and writes nothing on a refusal. With `--yes`, you verify it's you once
for all changes, with a count/type summary bounded to 200 characters (never
truncated). The summary also binds the complete plan: identities or avatars
changing while approval is pending refuse `operator_approval_stale`.

Before the first write, the writer checks the complete approved plan under its
lock. Each changed Fonso then gets its own normal `agent.set_avatar` transaction
and shared append, using the key `<batch key>:<agent_id>`. This avoids an oversized
shared entry and remains compatible with older replicas. A failure can leave a
partially written batch: the reply names exactly which Fonsos were written and
which remain. Retry with the original `--request-key` and unchanged manifest:
already written entries replay their cached replies, including identical genomes,
and the remaining entries apply after you verify it's you again for the batch. A completed
batch replays without Verify it's you.
Only the operator can apply manifests; flows and other modules are refused.

Verify: run the preview again (seed-only reports all entries skipped). Reverse:
apply a saved manifest of the old genomes with `--replace --yes`.

## Retire

```sh
ck agents retire Ada-2
```

The Fonso becomes `retired`; its id stays reserved and is never reused, and
its name claim is released. Any consent grants it held stop covering requests.

To retire several Fonsos and verify it's you only once, list their names or ids:

```sh
ck agents retire Ada-2 Beatrice
```

If the batch stops partway through, rerun with the same Fonso ids and a fresh
request key (omit `--request-key` to generate one). Use ids when retrying:
retirement releases a Fonso's name. The batch reports retired or merged Fonsos
as `already retired`, without writing. Only Fonsos still live need Verify it's you.

Verify: `ck agents show <agent-id>` shows the retired identity.

Reverse: none. A retired Fonso cannot be brought back; create a new one.

## Correct stored Fonso workspaces

Heads and hirees belong to their project's workspace and should store no
workspace of their own, with their name claim in the project's workspace. An
older registry may hold stored workspaces or claims in the wrong place.

```sh
ck agents repair-workspaces          # preview: what would change, or why it is refused
ck agents repair-workspaces --yes    # send the correction, after you verify it's you
```

The preview never writes. If it reports a refusal (for example two Fonsos
whose names would collide in the target workspace), `--yes` will refuse the
same way; resolve the collision first, for example by renaming one Fonso.

Verify: `ck agents repair-workspaces` (the preview) reports nothing to change.

Reverse: none as a single command. The change is journaled; rename or move
Fonsos individually if needed.

## Where a Fonso is

```sh
ck agents where Ada-2              # from the local claim cache
ck agents where Ada-2 --refresh    # refresh claims from engram first
```

The answer says whether the claim is known and which machine holds it. Reads never
wait for engram unless you pass `--refresh`.

With sharing on, a new Fonso's claim is read right after the Fonso is created,
whether it was created on this machine or arrived from another machine through
the shared log. The read runs in the background, so the create itself never
waits for engram; `known` turns true once that read finishes, usually
reporting the Fonso as unclaimed.
