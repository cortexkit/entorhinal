# broca agent-data 0.4.2 reader samples

Samples for Entorhinal of what broca (built against `cortexkit-role-agent-data` 0.4.2) answers
and accepts on the `agent-data` internal service during a restore from an archive file.

They were written by the test
`archive::restore_naming_the_archives_cut_reopens_the_session_and_abort_keeps_the_archived_copy`
in `crates/broca-module-serve/tests/agent_data.rs` (module `tests/agent_data/archive.rs`), run
with `BROCA_AGENT_DATA_SAMPLES=<dir>`. The session is synthetic: harness `broca`, session
`archivable`, in a scratch project folder. The session ref hashes only harness and session, so no
path appears in any sample.

The scenario, all on one computer:

1. The session is archived: `prepare`, `export` and `release {archive}` under cut
   `0123456789abcdef0123456789abcdef`. broca writes the archive tombstone.
2. A restore under cut `abababababababababababababababab` imports with
   `sourceCutId = 0123456789abcdef0123456789abcdef`, then the driver aborts it.
3. A restore under cut `fedcba9876543210fedcba9876543210` asks `diverged` (the test asserts
   `at_cut`; the driver aborts a restore on anything else), then imports and activates with the
   same `sourceCutId`. The tombstone is removed and the session takes reads and sends again.

| File | What it is |
| --- | --- |
| `describe-reply.json` | `agent_data.describe` result, with `formats` |
| `release-archive-request.json` | `agent_data.release` params of step 1, in the archive form |
| `release-archive-reply.json` | broca's `release` result: `{"enforced": true}` |
| `diverged-request.json` | `agent_data.diverged` params of step 3 (no `sourceCutId`: `diverged` refuses it) |
| `diverged-reply.json` | broca's `diverged` result: the ref is `at_cut` |
| `import-request.json` | `agent_data.import` params of step 3, with `sourceCutId` |
| `import-reply.json` | broca's `import` result for it |
| `activate-request.json` | `agent_data.activate` params of step 3, with `sourceCutId` |
| `activate-reply.json` | broca's `activate` result: `{}` |
| `abort-request.json` | `agent_data.abort` params of step 2, with `sourceCutId` |
| `abort-reply.json` | broca's `abort` result: `{}` |

Each file is the JSON value of the request's `params` or the reply's `result`, pretty-printed with
sorted keys and a trailing newline. Member order on the wire may differ; a reader must not depend
on it. The `import` reply's `digest` and `endOffset` describe the synthetic session's export
stream; treat them as examples of the shape, not fixed values.

broca accepts `sourceCutId` and needs nothing from it: it finds the session by its ref and checks
the bytes against the digest the door serves with them. The step and idempotency key use the
restore's `cutId`; `sourceCutId` is part of the request a repeat is compared with.

`SHA256SUMS` lists the digest of every sample (`shasum -a 256 -c SHA256SUMS`).
