# cerebellum agent-data archive and restore samples (v1)

Real replies from cerebellum's agent-data participant
(`crates/cerebellum/src/agent_data.rs`), recorded through the module's real
route handler (`handle_route_request`, admitted as `reserved:entorhinal`) with
the unit tests' fake session door. Contract: `cortexkit-role-agent-data`
0.5.1, wire `agent-data/v1`. Recorded from cerebellum `main` at
`8af0c0419` (checkpoint version 3 writer) by the ignored test
`agent_data::tests::archive_recorder::record_archive_and_restore_samples`:

```text
CEREBELLUM_AGENT_DATA_ARCHIVE_RECORDING_OUTPUT=<dir> cargo test --locked -p cerebellum \
    --lib agent_data::tests::archive_recorder -- --ignored
```

Each file is `{name, frame, request, reply}`: `request` is the
`{method, params}` envelope sent, `frame` is `response` or `error`, and
`reply` is the frame body (`{"result": ...}` or the refusal body). Files are
pretty-printed; member order is serde_json's sorted order.

Synthetic values only: agent ref `agent-x` (ref kind `agent`), archive cut
`bbbb…`, restore cut `cccc…`, archive id `0123456789abcdef0123456789abcdef`.
Each restore scenario starts from its own fake door and first archives
`agent-x` flagged `person_browser`, so all restores read the same archived
item.

| File | What it shows |
|---|---|
| `describe.json` | `archive: true`, `formats.writes.agent` and `reads` = `cerebellum-flags/1`, store `cerebellum-marks/v1` with `sync_class: shared_merged`, and the `carried_import` feature |
| `archive-prepare.json`, `archive-export.json` | the archived cut's one item (flagged agent) |
| `archive-release.json` | archive form of release → `{enforced: true}`; local flags stay, and later local tool calls for the ref are refused `agent_moved` |
| `archive-status-after-release.json` | `released` |
| `restore-new-computer-diverged.json` | no local flags → `at_cut` |
| `restore-new-computer-import.json` | import with `sourceCutId`: item found under the archived cut's sessionRef, read with the restore cutId; the archived flags are held, not yet applied |
| `restore-new-computer-activate.json`, `restore-new-computer-status.json` | `{}` applies the held flags, then `activated` |
| `restore-writing-computer-diverged.json` | the computer that wrote the archive → `at_cut`, answered without door I/O |
| `restore-writing-computer-import.json`, `restore-writing-computer-activate.json` | activate adds the archived flags to the ones already there |
| `restore-abort-import.json`, `restore-abort.json`, `restore-abort-status.json` | abort after a restore import on a computer with flags of its own: `{}`, step `aborted`; the held archived flags are discarded and the local flags stay |
| `restore-unrecorded-flags-diverged.json` | a computer with flags but no record of them at a cut answers `at_cut` without door I/O, as every `diverged` does while the agent's labels are readable |
| `refused-source-cut-id-on-diverged.json` | `sourceCutId` on `diverged` → `invalid_request` |

Behaviour notes for entorhinal:

- `import` reads the archived flags and holds them in the checkpoint;
  `activate` adds them to the local flags (a union, so nothing local is
  lost). `abort` discards the held flags and removes nothing local.
- `sourceCutId` is used only to derive the door sessionRef of the archived
  stream; `session.read` uses the restore's `cutId`. It is part of the saved
  request, so a repeat that adds, drops or changes it is `id_reused`.
- `diverged` never reads the door: the local store merges incoming flags
  with its own, so it answers `at_cut` while the agent's labels are readable
  and `unknown` when they failed to load.
- After either form of `release`, the released agent's tool calls on this
  computer are refused `agent_moved` until a move back or a restore of the
  agent activates here.

Check: `shasum -a 256 -c SHA256SUMS`.
