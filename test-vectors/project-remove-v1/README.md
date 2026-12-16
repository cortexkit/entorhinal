# Confirmed project and workspace removals

A Fonso is your long-lived AI partner.

These are real module handler responses. `standalone.json` records both
previews and mutations, local/paired Desktop and paired phone, the removal feed,
and recovery of a lost response by repeating the request key or enumerating.
`refusals.json` records caller and parameter refusals, a removal made stale
during the prompt, a live Fonso, and running folder jobs. `shared.json`
records two computers: previewed folders on the peer, both removals and a merge
through the hub, and the receiving computer's removal feed. The merge appears
as `merged_into` in the feed. The CLI uses the same preview and removal request
shapes recorded in `standalone.json`.

A removed registration is not a deleted directory. Workspace removal unplaces
its projects; project removal leaves the workspace. An unplaced project's
preview omits `workspace`. The digest covers all projects of a workspace, not
just the 200 displayed in the preview.

Regenerate from the workspace root on Linux, then refresh [SHA256SUMS](SHA256SUMS):

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- project_remove
(cd test-vectors/project-remove-v1 && sha256sum *.json > SHA256SUMS)
```
