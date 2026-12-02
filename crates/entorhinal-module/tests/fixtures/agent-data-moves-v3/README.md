# Thalamus agent-data move samples, v3

Recorded from the real-host move tests with the same recorder as v2
(`crates/thalamus-harness-module/src/wire/move_samples.rs`), by setting
`THALAMUS_TEST_AGENT_DATA_MOVE_SAMPLES_DIR`. Each file is the body of a daemon frame
(`{"result": ...}` for a reply, the refusal body for an error), except the
`*-request.json` files, which are the `{"method", "params"}` request bodies a driver
sends.

Hosts: OpenCode 2.4.3, Pi 1.7.0, Claude Code 2.1.332, on Linux. Wire: `agent-data/v1`
read and written with `cortexkit-role-agent-data` 0.4.2.

Tests that recorded them (all passed):

- `runner::tests_opencode2_real::agent_streams::real_opencode2_moves_between_servers_and_renders_the_same_next_request`
- `runner::tests_opencode2_real::agent_streams::real_opencode2_rebuilds_after_return_and_renders_the_same_next_request`
- `pi_hosted::tests::real::on_demand::real_pi_moves_between_folders_and_renders_the_same_next_request`
- `pi_hosted::tests::real::on_demand::real_pi_rebuilds_after_return_and_renders_the_same_next_request`
- `runner::tests_claude_code_real::agent_streams::real_claude_code_move_preserves_next_request_except_device_id`
- `runner::tests_claude_code_real::agent_streams::real_claude_code_rebuilds_after_return_preserving_request_except_device_id`
- `agent_data::receive::tests::version_refusal_does_not_leave_staging`, only for
  `opencode2/import-incompatible-format*.json`: a stand-in OpenCode 2 server, with the
  request answered by the daemon's own agent-data handler as in every other sample.

Each harness folder (`opencode2/`, `pi/`, `claude-code/`) holds the same file names,
except that `import-incompatible-format*.json` exists only in `opencode2/`.

## Changes from v2

- `describe.json` carries `formats` (agent-data 0.4.2, CONTRACT.md §7.1). A format is
  `<harness>/<harness version>/<frame version>`; the frame version is 1. `writes` maps
  each ref kind to the format of the harness version this computer launches, and
  `reads` lists exactly the `writes` values: moves between different harness versions
  are refused until that pair passes a real test.
- One rule for every ref kind: `describe` declares a ref kind, in `ref_kinds` and in
  `formats.writes`, only when that harness's host is enabled and installed on the
  computer answering. A computer that can't host a chat of that harness then refuses the
  move at Entorhinal's ref-kind check, before the source freezes, instead of at
  `import`. An enabled OpenCode 2 host whose version can't be read yet still answers
  `describe` with `unavailable`.
  - Each `describe.json` is now recorded on the receiving computer once its move
    receiver runs, so it lists only the harness that receiver hosts: `opencode2-session`,
    `pi-session` or `claude-code-session`. In v2 every `describe.json` listed all three
    ref kinds.
- `prepare.json`: each item's `format` is now the conversation's
  format, such as `pi/1.7.0/1`, built from the harness version recorded in the runner
  state. In v2 it was `thalamus-agent-stream/v1` for every harness.
- The exact return (`return-exact-*`) was already a restore from the archive file the
  source released to (CONTRACT.md §9). Now `return-exact-import` and
  `return-exact-activate` are sent with `sourceCutId` (the cut the archive was sealed under,
  `3ca04221932c46e1bddce3c22c15ad97`); `return-exact-diverged` is not. The replies are
  unchanged in shape: the closed copy is reopened without downloading the archive.
- New `return-exact-import-request.json`, `return-exact-activate-request.json` and
  `return-exact-abort-request.json`: the restore-time request bodies carrying
  `sourceCutId`. The restore's own `cutId` still keys the steps.
- New `return-exact-abort.json` (`{}`) and its request: before the restore that
  completes, one restore attempt under another `cutId` is imported and then aborted,
  and leaves the closed copy for the restore that follows.
- New `return-exact-import-other-source.json` and its request: right after the restore's
  `import`, the same `import` naming another `sourceCutId` (`0f0f…0f`) is refused
  `id_reused`. The restore's `cutId` keys the step, and a different `sourceCutId` is a
  different request.
- New `opencode2/import-incompatible-format.json` and its request: an `import` of a cut
  written by OpenCode 2.4.2 on a computer running 2.4.3 is refused
  `incompatible_version`, with `found` `opencode2/2.4.2/1` (the item's format) and
  `required` `opencode2/2.4.3/1` (this computer's only read format for that ref kind).
- The advanced return (`return-advanced-*`) is still a move back from another
  computer, without `sourceCutId`.

## Personal data

The recorder refuses to write any value naming an email address, a home, temporary or
private folder, or an account or user id. The finished files were scanned again for
user names, host names, home paths, email addresses, tokens, keys and passwords:
nothing was found. Session references and cut ids are opaque hashes; the runner-state
excerpt shows text and blob cells only by their length.

`SHA256SUMS` pins every file in this folder except itself.
