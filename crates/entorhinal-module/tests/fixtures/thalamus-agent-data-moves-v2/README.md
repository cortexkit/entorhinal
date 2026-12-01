# Thalamus agent-data move samples, v2

Wire bodies that Thalamus's agent-data move participant (`thalamus-harness-module`,
built with `test-support`; the participant is compiled off in shipping builds)
answered during the real-host move tests, one folder per harness:

- `opencode2/` — OpenCode 2.4.3
- `pi/` — Pi 1.7.0
- `claude-code/` — Claude Code 2.1.332

Each `<step>.json` is the exact response or error body the daemon route would send.
`runner-state-frame.json` is not a wire body: it is a privacy-filtered excerpt of the
runner-state frame that ends the sealed cut (frame header, offsets, payload size, the
session fields and the first row of each runner table, with text and blob cells
replaced by their lengths).

## What changed from v1

v1 showed three places where Thalamus did not match `cortexkit-role-agent-data` 0.4.x.
All three are fixed here:

1. **`describe` declares `"archive": true`.** Release to an archive target already
   worked (`release-archive.json` answers `{"enforced": true}`); v1 did not declare it,
   so Entorhinal would never have sent an archive release.
2. **`describe` declares `"external": false`** (v1: `true`). A Claude Code
   conversation travels inside the Engram stream like the other harnesses, and
   prepare already listed `"external": []`. No external copy or check step existed
   in Thalamus, so nothing else was removed.
3. **The runner-state frame is written by prepare, not export.** In v1, export
   appended the frame after prepare's end (Claude Code: prepare `endOffset` 14544,
   export 22147), so a cut sealed with prepare's values left the runner state out.
   In v2, prepare covers the harness history, appends the frozen runner state, and
   returns the end and digest that include it. Export writes nothing and answers the
   same end:

   | harness     | frame start | prepare `endOffset` | export `endOffset` |
   |-------------|------------:|--------------------:|-------------------:|
   | opencode2   |        3142 |               10349 |              10349 |
   | pi          |        5383 |               13219 |              13219 |
   | claude-code |       14557 |               22160 |              22160 |

   `runner-state-frame.json`'s `endOffset` equals prepare's `endOffset` in every
   folder. The test rig now seals the cut with prepare's values before export, so
   these runs also show that export needs neither a write nor Engram once the cut is
   sealed.

Offsets, digests, session refs and run ids differ from v1 because they come from new
runs; the file set is the same.

## How they were recorded

The nine real-host move cases (three per host: the freeze-blocks-send-until-abort
case, the move case and the rebuild-after-return case), with
`THALAMUS_TEST_AGENT_DATA_MOVE_SAMPLES_DIR` naming the output folder, on the Linux
build server with the pinned hosts fetched by `probes/opencode-linux/fetch.sh`,
`probes/claude-code-linux/fetch.sh` and `npm ci --prefix pi-extension/thalamus`:

```
cargo nextest run --locked -p thalamus-harness-module --features test-support --lib \
  --run-ignored only -E 'test(/real_(opencode2|claude_code|pi)_(agent_data_freeze_blocks_send_until_abort|moves_between|move_preserves|rebuilds_after_return)/)'
```

All nine passed. The recorder refuses to write any body holding an `@`, a home,
`/tmp/` or `/private/` path, or an account or user id; the bodies were also scanned
by hand for e-mail addresses, paths, host names, tokens and keys, and hold only
synthetic agent ids (`agent-1`, `cc-cross-folder`, ...), generated ids and hashes.

`SHA256SUMS` covers every file except itself and this README.
