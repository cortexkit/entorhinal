# Prefrontal `agent-data/v1` samples

`replies.json` contains successful replies for all ten participant operations and a
typed `prepare` refusal. Each record names the destination of the call (`node`),
the `request` (`method` and `params`), and the `reply` (`result` or `error`, with
the transport envelope omitted). The replies come from Prefrontal's participant
handler serving `reserved:entorhinal` with two scratch stores, a fake Engram door,
and a fake receiver. The `2222…` cut is aborted; the `1111…` cut is transferred,
activated, and released. The prepare, export, and import replies for `1111…`
refer to the same stream. `prepare-busy` is captured while the origin is writing
an ask answer, before the cut is prepared.

`describe` declares `prefrontal-agent/3` for new writes, matching the stream
produced by `prepare` and `export`. Readers still accept `/1` and `/2` streams.

Prefrontal is a required participant: `describe` omits `optional` because
Prefrontal runs on every computer an agent can move to. If Prefrontal has data
to carry and is missing on the destination, the move aborts. Do not mark
Prefrontal optional. Its participant requires `ref_kind: "agent"` with the
agent ID; `prefrontal-agent` names the store, not a reference kind.

`requests/` holds driver captures from the Entorhinal repository at `e0d0ec8`,
including the release form with `holderBox`. The Rust test decodes the 14
participant requests per file with `cortexkit-role-agent-data` 0.4.0 and checks
that encoding preserves their parameters, including the exact session refs. The
two preceding registry calls in each file are retained for provenance; they are
not participant operations.
The copied requests use `opencode-session` and are decoder checks, not
requests sent to Prefrontal's participant. The handler samples in `replies.json`
use the whole-agent `agent` ref kind.

`agent-data-0.4.0-archive.json` pins the archive declaration, release with a cut
id distinct from the archive id, and archive release idempotency cases from the
contract's `replies.json`, `requests.json`, and `idempotency.json`. The archive
tests substitute Prefrontal's agent ref and exercise those cases through the
participant handler.

From the repository root, check the files with:

```sh
cargo nextest run --locked -p prefrontal-core-module --lib --bins -E 'test(/runtime_tests::agent_move::vectors::/)'
```

Set `UPDATE_PREFRONTAL_AGENT_DATA_VECTORS=1` on that command to regenerate
`replies.json` and `SHA256SUMS`. It leaves the copied requests untouched. These
tests check Prefrontal's served replies and the request decoder; Entorhinal
must separately check the pinned replies against its real driver before
Prefrontal advertises `agent-data/v1`.
