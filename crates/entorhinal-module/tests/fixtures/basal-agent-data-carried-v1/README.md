# Basal carried agent data (v1)

Captured from Basal's `agent-data` service by
`basal_agent_data_carried_vectors_match_service`. The caller is the attested
`reserved:entorhinal` principal on the internal service. Each exchange
contains its request and either a RESPONSE (`reply`, with a `result` envelope)
or the body of an ERROR frame (`error`). All identifiers are synthetic.

- `late.json`: a receiver describes its support and imports and activates a
  stream after the move. Agents and Projects answers that the cut is waiting.
- `move.json`: a receiver compares, imports and activates the same stream
  under a subsequent cut. The stream still has its original `sessionRef`.
- `refusals.json`: Basal refuses to import a trimmed `basal-flows/1` stream.

The recorder admits a synthetic flow through the normal source handler.
Receivers read the original stream without a sealed cut; activating the flow
leaves it disabled pending local approval.

Regenerate on Linux with:

```sh
BASAL_WRITE_VECTORS=1 cargo test -p basal-module --lib basal_agent_data_carried_vectors_match_service --locked
```
