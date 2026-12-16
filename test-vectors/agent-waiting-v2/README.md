# Served agent waiting v2

The receiver records data that is already here but has not been imported and
activated by a participant. These samples seed two rows through the store's
activation transaction and update their reasons through the store. The move
driver does not carry missing modules yet.

- `where.json`, `where-many.json`, `moves.json`, and `move-status.json` show
  `waiting_modules` sorted by module or omitted when empty. Each entry has
  `module`, `since_ms`, and `reason`: `not_installed`, `format_unreadable`, or
  `import_failed`. Only `import_failed` includes the participant's refusal in
  `detail: {code, message?}`. The batch location read omits unknown agents.
- `marker.json` shows `agent.waiting` at startup, after adding two rows in one
  commit, after each reason change, and after each removal. The marker is a
  revision hint, not a cursor or an event payload; re-read for current state.
- `waiting-for.json` is unchanged from v1. The calling module can only see its
  own waiting status, cut and timestamp, not other modules' rows or reasons.

Regenerate the JSON and SHA256SUMS together, from the workspace root:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- agent_waiting_records_match_published_files
```

Run the same filtered test without `ENTO_WRITE_SERVED_VECTORS` to compare the
sample and checksum bytes with the current handlers and publisher.
