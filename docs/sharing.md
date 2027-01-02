# Sharing between machines

A Fonso is your long-lived AI partner.

How to share projects, workspaces and Fonsos across your machines through the
identity log on your NATS hub, and how to name each machine. The rules behind
these commands are in [hub-log-contract.md](hub-log-contract.md).

What is shared: projects, workspaces, project placement, root keys, which
computers have folders, Fonsos and their names, and machine display names.
What is not: folder paths, bindings, approvals, owned-remote choices,
sessions, consent grants and local move checkpoints. Each machine keeps its own.

Each computer publishes its own folder facts in the background, separate from
folder writes. Publishing waits until all current members advertise support and
retries if the hub is unavailable. Removed computers' rows are not shown.
An aggregated bootstrap or join snapshot never carries these facts: each
computer reports its folders again after installing the new fleet log, so a
computer that is offline during that change is absent until it reconnects.

The hub also coordinates Fonso residence, role leases and Fonso moves. Those
records are separate from the identity log.

## Check the current state

```sh
ck projects log status
```

Reads local state only: the sharing state, `lastAppliedPosition`,
`lastSeenHead`, `pendingWriteCount`, and any recorded error. See
[Status](hub-log-contract.md#status) for the reply fields.

## Enable on the first machine

1. Make sure Fonso identity has been imported from the executive (the
   `prefrontal-core` module, which held Fonso identity before entorhinal). If this
   fleet has no Fonsos at all, you will pass `--without-agents` instead.
2. Enable:

   ```sh
   ck projects log enable
   # or, only when there are no Fonsos to import:
   ck projects log enable --without-agents
   ```

   Approve at Verify it's you. On an empty hub, this writes a snapshot of this
   machine's shared registry. Declining leaves sharing off and publishes nothing.
   A brand-new machine (no projects, workspaces or Fonsos, and an empty hub)
   starts its registry without Verify it's you, because setup's own confirmation
   covers it; `ck setup` runs this step itself.

Refusals, all before anything changes:

| Code | Meaning |
|---|---|
| `agents_not_imported` | No Fonsos and no import yet. Import first, or pass `--without-agents` if there are truly none. |
| `invalid_request` | `--without-agents` was passed but Fonsos or an import exist. |
| `authority_not_cut_over` | Fonsos exist but the import was never completed. |
| `join_requires_empty_registry` | The log already has entries from another machine and this registry is not empty (see below). |
| `hub_not_ready` | The hub backend is not ready to enable sharing. |

Verify: `ck projects log status` shows `enabled`, with
`lastAppliedPosition` equal to `lastSeenHead` and `pendingWriteCount` 0.
`pendingWriteCount` counts retained pending rows, not hub write attempts.

### After restoring a computer that was alone

If you restored the whole store, Fonsos and Projects starts sharing again when
it can reach the hub. Your restore confirmation covers starting the list, so
there is no second prompt. If the hub still has a list written entirely by this
computer, CortexKit sets it aside and starts a new list with the restored data.
It never replaces a list with entries from another computer; the ordinary join
rules still apply. If health asks you to update CortexKit or Vault, update the
named part so the list can finish setting up.

If you take back the restore with `ck restore --undo`, Fonsos and Projects goes
back to the earlier list. If the restore already made a new list on this
computer's hub, taking it back may set that list aside and fill an empty hub
from the earlier store before sharing resumes.

### After unpairing your other computers

If this computer followed another one and no other computer is paired here,
you can make this one your main computer. It keeps its projects, folders and
Fonsos. Fonsos that ran somewhere else stay marked that way, and archived
Fonsos stay archived. If you pair the computers again later, they can join
normally.

## Join from another machine

A machine can join without a review only with an **empty** registry: no
projects, workspaces, Fonsos, or packages that somebody chose to install.
Starter packages, which every new computer gets by itself, do not count.

```sh
ck projects log enable
```

An empty registry can also join automatically when it finds a complete hub
snapshot. Enabling explicitly starts the join without waiting for that check.
The machine installs the snapshot and follows later entries. Give each
shared project a folder here with `ck projects attach`
([projects-and-roots.md](projects-and-roots.md#attach-a-checkout-on-another-machine)).

A non-empty local registry cannot join a populated hub
(`join_requires_empty_registry`, with the local counts). If another machine
starts the hub while Verify it's you is open, this machine checks the hub
again after you approve and follows the same join rule instead of saving a
bootstrap plan.

To move a computer that already shares through another hub, use
`ck hub join`. It refuses while a Fonso is archived on that computer
(`join_archived_agents_present`), or while a Fonso it would bring is archived
on the computers it joins (`join_agent_archived_in_fleet`). Restore those
Fonsos first, then join. Fonsos held or archived by another computer stay
behind and do not block the join. Before confirming, check which installed
packages this computer will lose and which Fonsos use them. A package isn't
lost if the other group has it at another version. The review also names
projects that lose their chosen memory pack. The join doesn't bring over
packages or memory pack choices from this computer.

If a first-machine enable is interrupted after saving its plan, the machine
finishes that plan in the background, including after a restart. Running
`ck projects log enable` again resumes it. Shared writes refuse
`identity_log_enabling` during bootstrap.

## Name each machine

Moves target a machine by its display name, so name every machine after it is enabled:

```sh
ck projects log name "Studio"
```

The name is trimmed and must be 1–64 characters. A machine can name only itself.
It refuses `identity_log_disabled` before the log is enabled,
`identity_log_enabling` during bootstrap, and `self_author_unknown` until this
machine has read its own identity from the log.

Other machines learn the name through the log tail. Reverse: set a different
name.

## Take a role

`role.take` requires hub sharing and Verify it's you. After checking
the caller and validating the request, it refuses `identity_log_disabled`
when sharing is not enabled, or `hub_not_ready` when sharing is enabled but
the hub backend has not been selected. Neither refusal asks you to verify it's you or writes.
Local role leases still work with sharing off.

## Turning sharing off

There is no operation that disables the log once it is enabled.

## When something is wrong

- `legacy_sharing_unsupported` means this registry store shares through engram.
  This build carries over **neither shared nor local-only data** from that
  store. Move its folder aside and keep it; do not delete it. Start with a new,
  empty registry. If this account's registry already lives on the hub, the
  computer joins it automatically; run `ck projects log enable` to join at once.
  Otherwise, to start a new shared registry, import Fonsos first and run
  `ck projects log enable`, or run `ck projects log enable --without-agents`,
  then approve at Verify it's you.
- If the hub log is not ready or has stopped advancing, local reads still
  use the last committed state. Check `ck projects log status` and
  `ck health entorhinal` before retrying a shared write.
