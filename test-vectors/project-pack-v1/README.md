# Name-only project packs

A Fonso is your long-lived AI partner.

`served.json` captures `project.set_pack`, `project.get_pack`, and
`project.pack_change_preview` through the real handler, including refusals for
an uninstalled package, a locked version mismatch, and an incompatible kind.
The name-only storage row and the project use are written together. The reply
still carries the locked package identity; `local` describes that archive.

Historical captures in `memory-pack-v1` stay unchanged. `set-installed` and
`explicit-clear` replace `set-pack-reply.json` and `clear-pack-reply.json`.
`wrong-version` replaces the historical other-version checks in
`set-pack-not-project-pack.json`, `set-pack-untrusted-publisher.json`, and
`set-pack-blocked-version.json`: setting a pack no longer fetches the requested
version. `not-project-pack` shows the refusal for an installed package of the
wrong kind.

Run `fleet_context_and_name_only_pack_wire` to compare with the handler. To
regenerate the capture, set `ENTO_WRITE_SERVED_VECTORS=1` for the same test and
update `SHA256SUMS`.

`phone-kind.json` and `phone-pack.json` capture a paired phone setting and clearing
the kind and memory pack, and previewing a pack without confirmation.
`phone-refusals.json` shows a declined device check and refusal of a phone route
that claims to act as a Fonso. `phone-preview.json` shows a paired phone previewing
an exact version and setting it with confirmation. A clear preview reports the
bundled fallback and the number of memories it would leave out of nightly upkeep,
or that the count is unavailable because Magic Context is absent. A set request
whose version no longer matches the install lock gets `pin_conflict`. Compare or
regenerate with
`cargo test --workspace --all-targets --locked -- phone_project_settings`, setting
`ENTO_WRITE_SERVED_VECTORS=1` only to regenerate. Then run
`shasum -a 256 *.json > SHA256SUMS` inside this directory.

`kind-preview.json` compares the paired phone (`phone-` cases) and Direct
(`direct-` cases) routes for previewing a proposed kind without writing it.
The Direct cases have an explicit `current_pack`; that pack still takes
precedence over the previewed default. The Magic Context stand-in covers all
three clear-preview `default` states: `chosen` (a kind default or the bundled
fallback for `domain: null`), `unresolved` (no matching pack), and `conflict`
(multiple matching packs). It also covers `count_unavailable` when Magic Context
is absent. Both routes refuse requests that supply `domain` and `name` together.
On older builds, an otherwise valid proposed-kind request returns
`invalid_params` because `domain` is unknown. Clients can use that refusal to
detect that proposed-kind preview is unavailable.

Compare or regenerate with
`cargo test --workspace --all-targets --locked -- phone_project_settings_kind_preview`,
setting `ENTO_WRITE_SERVED_VECTORS=1` only to regenerate. Update `SHA256SUMS` as
above after regenerating.
