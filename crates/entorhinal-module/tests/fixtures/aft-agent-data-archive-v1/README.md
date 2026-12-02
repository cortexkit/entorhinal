# AFT agent-data archive and restore samples

Wire samples recorded through AFT's real agent-data participant
(`crates/aft-edit/src/agent_data/participant.rs`) with
`cortexkit-role-agent-data` `=0.4.2`. They were written by the test
`agent_data::archive_tests::archive_and_restore_wire_samples` with
`AFT_AGENT_DATA_ARCHIVE_SAMPLES` set, run with
`cargo test -p aft-edit --lib -- agent_data` on Linux.

Each file is one exchange in the agent-data envelope (contract §3):
`request` is `{"method", "params"}` and `response` is `{"result": <reply>}`.

## The run

One computer holds a Pi session (`sessionRef`
`abcdef0123456789abcdef0123456789`) with one undo entry. The test fixture
plays entorhinal and engram's session door in memory; the participant,
the history stores and the cut journal are AFT's real code.

1. `01-describe.json`: `describe`. AFT declares `archive: true` and
   `formats`: it writes `aft-session/v1` for both `opencode-session` and
   `pi-session`, and reads `aft-session/v1`.
2. `02-release-archive.json`: after `prepare` and `export` under cut
   `7f3a9c2e5b8d41f6a0c3e9b7d2f84a15` (not recorded), `release` to archive
   `fedcba9876543210fedcba9876543210`. The reply is `enforced: false`:
   AFT records the tombstone but does not yet block later local writes.
3. `03-restore-diverged.json`: `diverged` under the restore's own cut
   `0123456789abcdef0123456789abcdef`, with no `sourceCutId` (the contract
   refuses it on `diverged`). The answer is `at_cut`.
4. `04-restore-import.json`: `import` with `sourceCutId` naming the
   archived cut. This computer still holds AFT's closed copy of that cut,
   so AFT reopens it instead of reading the door. The item carries the
   archived stream's `endOffset` and `digest`.
5. `05-restore-activate.json`: `activate` with the same `sourceCutId`.
6. `06-restore-abort.json`: `abort` with `sourceCutId`, under a second
   restore cut `00112233445566778899aabbccddeeff` after an `import` there
   (not recorded). Abort keeps the closed copy and the pre-archive history.

The digest and `endOffset` in `04` depend on the undo entry's timestamps,
so a new run records different values for those two fields; every other
byte is stable.

`SHA256SUMS` pins the six files (`sha256sum -c SHA256SUMS` in this folder).
