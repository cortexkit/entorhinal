# cerebellum agent-data archive and restore samples (v1)

Real replies from cerebellum's agent-data participant
(`crates/cerebellum/src/agent_data.rs`), recorded through the module's real
route handler (`handle_route_request`, admitted as `reserved:entorhinal`) with
the unit tests' fake session door. Contract: `cortexkit-role-agent-data`
0.4.2, wire `agent-data/v1`. Recorded from the delivery's second commit
(checkpoint version 2 writer).

Each file is `{name, frame, request, reply}`: `request` is the
`{method, params}` envelope sent, `frame` is `response` or `error`, and
`reply` is the frame body (`{"result": ...}` or the refusal body). Files are
pretty-printed; member order is serde_json's sorted order.

Synthetic values only: agent ref `agent-x` (ref kind `agent`), archive cut
`bbbb…`, restore cut `cccc…`, archive id `0123456789abcdef0123456789abcdef`.

| File | What it shows |
|---|---|
| `describe.json` | `archive: true`, `formats.writes.agent` and `reads` = `cerebellum-flags/1` |
| `archive-prepare.json`, `archive-export.json` | the archived cut's one item (flagged agent) |
| `archive-release.json` | archive form of release → `{enforced: false}`; local flags stay |
| `archive-status-after-release.json` | `released` |
| `restore-new-computer-diverged.json` | no local flags → `at_cut` |
| `restore-new-computer-import.json` | import with `sourceCutId`: item found under the archived cut's sessionRef, read with the restore cutId |
| `restore-new-computer-activate.json`, `restore-new-computer-status.json` | `{}`, then `activated` |
| `restore-writing-computer-diverged.json` | flags unchanged since the archive's export → `at_cut`, answered from the local record only |
| `restore-writing-computer-import.json`, `restore-writing-computer-activate.json` | union import keeps the flags already there |
| `restore-abort-import.json`, `restore-abort.json`, `restore-abort-status.json` | abort after a restore import: `{}`, step `aborted`; no flags removed (import applied the union; abort is bookkeeping) |
| `restore-unrecorded-flags-diverged.json` | a computer with flags but no record of them at a cut falls back to the incoming cut, can't find a restored item without `sourceCutId`, and answers `advanced` |
| `refused-source-cut-id-on-diverged.json` | `sourceCutId` on `diverged` → `invalid_request` |

Behaviour notes for entorhinal:

- `import` applies the union of the archived flags immediately (moves and
  restores alike). `activate` and `abort` are bookkeeping: abort removes
  nothing, neither pre-archive flags nor the ones the restore added.
- `sourceCutId` is used only to derive the door sessionRef of the archived
  stream; `session.read` uses the restore's `cutId`. It is part of the saved
  request, so a repeat that adds, drops or changes it is `id_reused`.
- `diverged` answers from the local record of the agent's flags at its last
  export or import (checkpoint v2): `at_cut` while local flags are within it,
  `advanced` otherwise. Without a record it compares with the incoming cut's
  item, as before.

Check: `shasum -a 256 -c SHA256SUMS`.
