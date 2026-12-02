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

Each harness folder (`opencode2/`, `pi/`, `claude-code/`) holds the same file names.

## Changes from v2

- `describe.json` carries `formats` (agent-data 0.4.2, CONTRACT.md §7.1). A format is
  `<harness>/<harness version>/<frame version>`; the frame version is 1. `writes` maps
  each ref kind to the format of the harness version this computer launches, and
  `reads` lists exactly the `writes` values: moves between different harness versions
  are refused until that pair passes a real test.
  - `opencode2/describe.json` is now recorded on the receiving computer once its move
    receiver runs, because the OpenCode 2 format names the version of the server that
    computer runs (or, with no server running, what its configured executable
    reports). It lists all three ref kinds.
  - `pi/describe.json` and `claude-code/describe.json` are still recorded on the source
    before its receiver exists. With no OpenCode 2 host configured there, they list only
    `pi-session` and `claude-code-session`.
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
- The advanced return (`return-advanced-*`) is still a move back from another
  computer, without `sourceCutId`.

## Personal data

The recorder refuses to write any value naming an email address, a home, temporary or
private folder, or an account or user id. The finished files were scanned again for
user names, host names, home paths, email addresses, tokens, keys and passwords:
nothing was found. Session references and cut ids are opaque hashes; the runner-state
excerpt shows text and blob cells only by their length.

`SHA256SUMS` pins every file in this folder except itself.
