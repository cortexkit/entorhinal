# Prefrontal `agent_data.busy` detail samples

`replies.json` captures the real participant handler's reply for an agent
with one unfinished delegation and for the same agent with 55. Each record
includes the request and its `{"result": …}` reply, without the transport
envelope. The `detail.open_work` items have the same fields and newest-first
order as `agent.open_work`. The second reply gives the uncapped `total` and
sets `truncated: true` because the list has been cut to keep the encoded
`busy` entry under 6 KiB.

Regenerate `replies.json` and `SHA256SUMS` from the repository root:

```sh
UPDATE_AGENT_DATA_BUSY_DETAIL_VECTORS=1 cargo nextest run --locked -p prefrontal-core-module --lib --bins \
  -E 'test(/::agent_data_busy_detail_vectors_match_open_work_and_respect_entry_limit$/)'
```

Omit the environment variable to verify the captures instead. On a read-only
checkout, set `AGENT_DATA_BUSY_DETAIL_VECTORS_OUTPUT` to a writable directory
and copy the generated files back.
