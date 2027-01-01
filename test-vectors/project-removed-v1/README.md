# `project.removed` served replies

A Fonso is your long-lived AI partner.

These files record real module handler replies for `project.removed {}`:

- `removed-list.json` returns `{result: {projects: [...]}}` with four removed
  projects and omits one still-live project. `pj-alpha` was renamed before
  removal, so its entry carries the last known name (`Alpha Renamed`) and the
  latest `removed_at_ms`. `pj-beta` and `pj-gamma` share the same `removed_at_ms`
  and appear in `project_id` ascending order: the list is ordered by
  `removed_at_ms` descending, then `project_id` ascending. `pj-legacy` has a
  historical invalid timestamp, so its reply omits `removed_at_ms`.
- `removed-empty.json` returns `{result: {projects: []}}` when no project has
  been removed on this computer.
- `removed-caller-forbidden.json` records the `caller_forbidden` refusal for a
  non-admitted module caller (`reserved:prefrontal`). Unscoped local `Direct`
  callers and unclaimed paired desktops or phones are admitted; other module
  principals, Fonso-scoped routes, and flow-scoped routes are refused.

The projection is machine-local and journal-derived. It does not travel in
`project.shared` entries and is rebuilt from the journal.

Regenerate and verify the replies, README and SHA256SUMS from the workspace root:

```sh
UPDATE_VECTORS=1 cargo test --workspace --all-targets --locked -- project_removed
cargo test --workspace --all-targets --locked -- project_removed
```

(`ENTO_WRITE_SERVED_VECTORS=1` also regenerates the files.)
