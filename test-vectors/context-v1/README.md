# Fleet memory context

A Fonso is your long-lived AI partner.

`served.json` captures the real `context.project` and `context.session` handlers.
The project fixture named `xurl` uses certified `@cortexkit/memory-swe` 1.2.0
and its `memory-base` dependency. The test compares active and legacy replies
byte for byte at the same registry journal generation.
`locked-ahead-of-active` still reports 1.2.0.
`lock-only` reports the lock identity, `local: true`, and the cached
`memory-base` dependency, which is also local before activation.
`non-root-project-pack` and `non-root-persona` exclude sibling dependencies;
`root-persona` uses a generation marked degraded, the state used after an
active package is blocked. Context still reads that generation.
`flows-without-persona` has flow pins and no persona or Fonso memory pins.
The scratch checkout path is replaced with `<root>`.

Historical captures stay unchanged:

- `memory-context-v1/context-project.json`: `project.json` shows
  current replies for a registered project, an agentless unplaced project, an
  unregistered folder, and a Git worktree. The retired document data is gone,
  but `result.document` still reads `null` so the reply round-trips through the
  shared identity decoder.
- `memory-context-v1/context-session.json`: `ignored-agent-pins.json` replaces
  the two assistant cases that showed the legacy pin before and after revocation.
  The no-pin session is unchanged.
- `memory-pack-v1/agent-part-via-persona.json` and
  `memory-pack-v1/project-pack-set-blocked.json`: the two replies in
  `legacy-project-with-agent-pins.json` keep the project pack but ignore legacy
  Fonso pins. The fleet persona cases are in `served.json`.
- `memory-pack-v1/project-pack-v1.4-third-party.json`:
  `third-party-legacy-pack.json` replaces the reply that showed the legacy Fonso
  pin alongside a third-party project pack.
- `catalog-packs-v1/context.json`: `flow-status.json` replaces the fresh and
  stale flow cases with flows drawn from the active install generation.

`pin-status-projection.json` replaces the legacy-pin setup in the executable
`agent_identity_pin_status_projection_roundtrips` test. It shows the legacy pin
being ignored, then tests known and unknown status values, a missing state, and
invalid stored JSON through a Fonso memory profile in an active generation.

`session-held-here-hub.json` captures `context.session` on a computer with the
hub installed and a confirmed local holder at epoch 1. Readers include Magic
Context's strict session decoder, which uses `where` to decide whether the Fonso
lives here, and Entorhinal's served-vector round-trip tests, which check the
shared `cortexkit-agent-identity` whereabouts type.

The session envelope is unchanged. The hub fills in the existing whereabouts
fields, including the optional `holder_box` or archive metadata when applicable.
`read_at_ms` is the cached hub observation time, not the time of the request.
Unlike `agent.where`, an archived session keeps null `holder` and `holder_name`
and omits the redundant `where.agent_id`. Session move checkpoints retain the
stored `waiting_since_ms`, when present, without adding `waiting_ms`.

Run `fleet_context_and_name_only_pack_wire` to compare with the handler. To
regenerate the capture, set `ENTO_WRITE_SERVED_VECTORS=1` for the same test and
update `SHA256SUMS`.
Run `catalog_packs_v1_records_match_published_files` to regenerate the flow
status cases, or `agent_identity_pin_status_projection_roundtrips` to
regenerate the pin status cases, with the same environment variable.
Run `context_session_where_reads_held_here_hub_claim` to compare or regenerate
the hub session capture in the same way.
