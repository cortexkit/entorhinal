# Moving Fonsos

A Fonso is your long-lived AI partner.

How to move an idle Fonso to another of your machines, follow its progress, cancel
it, and allow or deny moves when a machine's lid closes. The rules behind these
commands are in [agent-move-contract.md](agent-move-contract.md).

## Before you start

- Hub sharing is enabled on both machines, and the target machine has a display
  name ([sharing.md](sharing.md)). The hub coordinates the move; the session
  door carries the data.
- Run `ck` on the computer that holds the Fonso (`ck agents where <agent>`).
  From a paired Alfonso Desktop, you can start and follow the move from another
  computer. The desktop sends it to the holder and asks you to confirm on the
  computer you are using. First register the asking desktop's approval key
  with the holder so it can verify your signed confirmation.
- The Fonso is idle: none of its sessions is running, and every module that
  keeps its data reports it idle.
- Both machines run entorhinal and the modules that keep Fonso data.
- Modules can keep data for the whole Fonso, not just its sessions. When an
  available module declares the `agent` ref kind, the move sends the Fonso ID
  to every module declaring that kind, together with any session refs it
  handles. Those modules must also be present on the receiver; otherwise the
  move stops rather than leaving Fonso data behind. A move back carries the
  Fonso ref again. With no declarer, move plans and requests are unchanged.
  The 256 live-ref limit counts only session refs, not the Fonso ref.
  Each module's routed set is also limited to 256 refs by the wire contract:
  a module handling both kinds can take 255 session refs plus the Fonso ref.
  A larger set refuses `live_ref_cap`, naming the module and its ref count,
  before busy checks or data transfer.
- Both machines run an entorhinal release that carries session bindings before you
  move a Fonso that has any session bindings. A machine on an older release
  refuses such a move (`receiver_precondition`, `participant_unavailable`
  naming `session-bindings`) without writing anything, but cannot finish
  cancelling it: its move stays open, retrying, until that machine is upgraded,
  after which it finishes aborting by itself.

## Move a Fonso

```sh
ck agents move Ada --to Studio
```

`--to` takes a computer display name (set with `ck projects log name`) or
the computer's 32-hex member id (the `holder` value `ck agents where`
prints). Approve the move at Verify it's you. The reply carries the
move's `cut_id` and its first step (`preparing`). The rest happens in the
background on both machines.

Common refusals, before anything is written:

| Code | What to do |
|---|---|
| `agent_busy` | The detail lists each busy session or module and why (`session_active`, `liveness_unknown`, a module's reason). End the sessions and try again. |
| `not_holder`, `claim_integrity_failed` | Run `ck agents where <agent> --refresh` and check which machine holds the Fonso. |
| `unknown_member` | No computer is named that here. The message names the computers it knows (`no computer is named "<to>" here; known computers: … (names from ck projects log name)`), and `detail` carries `{"to": "<given>", "known": [...]}` with every other member name, sorted. Use one of the known names, or the target's 32-hex member id. |
| `invalid_request` | The target is this machine, or the arguments are malformed. |
| `move_in_progress`, `move_cap` | The Fonso already has an open move, or this machine has four. |
| `participant_unavailable` | A module that keeps Fonso data is missing or not ready. |
| `receiver_format_unsupported` | The receiving computer runs a different version of a module (such as Third-Party Harnesses or Model Runner) whose data format does not match the sender's. Update both computers to matching versions and try again. |
| `identity_log_disabled` | Enable the log first. |
| `hub_not_ready` | Wait for the hub backend and residence watch, then try again. |

If the command reports an unknown outcome, run the printed retry line: it
reuses the request key and returns the existing move instead of starting a
second one.

## Follow a move

```sh
ck agents moves
```

Lists open moves on this machine, oldest first, then the 32 most recently
finished ones. Each shows the side (`source` or `receiver`), the other machine,
the step, and any hold, warning or diagnostic. Both machines list the same move
under the same `cut_id`. A move is finished on the source at `released` (or
`aborted`) and on the receiver at `done` or `taken_over` (or `aborted`).

`agent.move_status {cut_id}` returns one move; there is no separate `ck`
command for it.

After activation, the receiving machine releases engram's sealed-cut storage
reservation in the background. After cancellation, the machine that aborted
the cut releases it instead. This cleanup never delays completion or your next
move. The API replies include `cut_release` when cleanup exists: `pending`,
`released` (with `reservationDropped`), or `stopped` (with its refusal code).
`reservationDropped: false` is a successful release: another commit on the
machine still lists the cut. Until engram enables trimming, cleanup may remain
pending and retries every six hours. Ordinary temporary failures retry with
backoff, and restarting entorhinal preserves pending cleanup.

Verify the result: `ck agents where <agent> --refresh` names the target machine.

Things a move can report:

- A receiver participant's `diverged` answer of `unknown` or `advanced` blocks
  import and aborts the move. If the participant supplies a human-readable
  reason, `ck agents moves` shows it next to that participant and ref; the
  reason is also retained in move status and `ck agents where`. No reason is
  shown when the participant did not provide one.
- `release_not_enforced` warning: a module on the old machine cannot block writes
  to the Fonso's data. Do not use the Fonso on the old machine; anything written
  there becomes a fork.
- `abort_stuck`: a module refused to undo its part of the move. On the source,
  the Fonso stays frozen. Repair the named module, then retry (below).
- `held_as_fork`: the receiver could not activate the Fonso because both machines
  changed it. The move waits for you; entorhinal does not pick a side.
- `contract_violation`: a module replied outside the agent-data contract and
  needs repair.
- **Completed with losses**: a receiving participant reported that it dropped
  some entries while importing (for example, undo history kinds it cannot
  carry). The move still activates, but it is not a clean success:
  `ck agents moves` prints `completed with losses:` (or `import reported
  losses (move not finished yet):` before activation) and one line per
  participant, stream and reason with its count, exactly as the participant
  reported them. `agent.move_status` and `agent.moves` carry the same entries in
  `losses`, a list of `{participant, session_ref, reason, count}`. `session_ref`
  names the staged stream the participant imported: for a harness session it is
  the same value as the session's ref, so it can be looked up; for other kinds
  it is the participant's own stream handle. Import drops are recorded on the
  receiving machine only. A move also completes with losses if the receiver
  does not have an optional participant that sealed items. Both machines list
  one `optional_participant_absent` loss per skipped stream, with the source
  machine ID in `source` and its display name in `source_name` when known.
  The source keeps the optional participant's data, so a later move can still
  carry it: back to the source, or onward once the receiver runs that participant.
  Losses survive restarts. A move with no losses omits `losses`, and
  an aborted move shows none because nothing it staged was kept.

## Cancel a move

```sh
ck agents move-abort <cut_id>
```

Approve at Verify it's you. Run it on the machine whose side can still stop:

- On the **receiver**, until it starts activating the Fonso (steps up to
  `claimed`).
- On the **source**, until the handoff of residence starts. After that, the
  source's request is cleared and says the receiver must abort.

Once the receiver has started activating the Fonso, the move always
completes; the command refuses
`invalid_state` and changes nothing. Cancelling an already aborted move, or one
whose cancellation is under way, just shows its status.

Verify: `ck agents moves` shows the move as `aborted` on both machines, and
`ck agents where <agent> --refresh` names the original machine.

### Retry a stuck cancellation

When a move shows `abort_stuck`, fix the module named in its `diagnostic`
(`module_id`), then run the same
command again:

```sh
ck agents move-abort <cut_id>
```

The Verify it's you summary reads "retry stuck abort of move …". Only `ck` (the `Direct`
route) can retry a stuck cancellation. The module is asked once more; if it
still refuses, the move holds again. Restarting entorhinal also retries once.

## Lid-close moves

engram can move an idle Fonso off a machine when its lid closes, but only if you
allow it on that machine:

```sh
ck agents lid-close-moves on
ck agents lid-close-moves off
```

Changing the lid-close setting needs Verify it's you; setting it to its current value does not
ask for it. The default is off, and the setting is local to each machine. engram's
moves still pass every check above, including the idle check.

Reverse: run the command with `off` (or `on`).
