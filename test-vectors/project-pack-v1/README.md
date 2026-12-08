# Name-only project packs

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
