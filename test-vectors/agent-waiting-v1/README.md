# Served Fonso waiting v1

A Fonso is your long-lived AI partner.

The flat `waiting_modules` list was never emitted live and is replaced by [v2](../agent-waiting-v2/README.md), which the recorder now writes and verifies.

The receiver keeps waiting rows locally for move data not yet imported by a
participant. These samples use the served handlers, a held-here claim, and the
change publisher with a recording sink. They seed waiting rows through the
store's activation transaction; the move driver does not carry missing modules
yet.

- `waiting-for.json`: the owner finds its row and sees the cut and timestamp;
  another module and an unknown Fonso get `waiting: false`; a Direct caller is
  refused; the owner gets `waiting: false` after removal.
- `where.json` and `where-many.json`: two waiting modules, one, then none.
  Module IDs are sorted, and `waiting_modules` is omitted when empty. The batch
  also shows the existing omission of unknown Fonsos.
- `marker.json`: `agent.waiting` in `entorhinal.changes`, at startup, after adding
  two rows in one commit, and after each removal. The value is a revision hint,
  not a cursor or an event payload; re-read to get current state.

Regenerate the JSON and SHA256SUMS together, from the workspace root:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- agent_waiting_records_match_published_files
```

Run the same filtered test without `ENTO_WRITE_SERVED_VECTORS` to compare the
sample and checksum bytes with the current handlers and publisher.
