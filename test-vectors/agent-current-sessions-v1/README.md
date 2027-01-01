# Current local Fonso chats (`agent-current-sessions/v1`)

`samples.json` records replies from the management handler and notices from its
watch transport. It shows a watch opening, two pages of the same list, the
complete list with sharing off, a new head registration (despite an earlier
clock timestamp), and that Fonso disappearing when its move starts. The
fixture's registration revisions are normalized to consecutive values in
registration order because the registration clock is shared by other tests.
List revisions, watch sequences and page cursors are not normalized.

Open the watch with `{}` and read `agent.current_sessions` from the first page
on each `resync`, including the opening notice. The watch cursor is local to the
stream. Use the query's `next_cursor` to advance pages until it is null; if a
page refuses `invalid_cursor`, discard the partial list and start again. The
same query revision and incarnation guarantee identical list contents except
for liveness. A notice need not change the query revision.

From the repository root, regenerate with:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- current_sessions_served_samples
(cd test-vectors/agent-current-sessions-v1 && shasum -a 256 samples.json > SHA256SUMS)
```
