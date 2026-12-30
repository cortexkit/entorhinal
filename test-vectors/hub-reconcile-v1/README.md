# Split hub history reconciliation (v1)

`unadvertised.json` records a Direct apply against an open incident when the
running Callosum does not advertise `permission-recovery/v1`. The test using
this vector also checks that the refusal never shows an operator presence prompt.

`report.json` records a Direct preview with named projects, computers and
Fonsos. `hub_added` shows what survives after the common prefix. A Fonso
name collision previews the name that carry will write. The report digest
binds both branch previews and the witnesses.

`apply-running.json` shows the immediate reply after backup and checkpoint.
`status-waiting-permissions.json` shows the registry restored with renamed
Fonsos while Callosum still waits for permissions. `status-done.json` shows
Callosum confirming completion. `status-failed.json` shows a terminal replay
failure after the surviving branch changed. The recordings replace only the
temporary registry directory in backup paths with `/example/registry`.

Regenerate with `ENTO_WRITE_SERVED_VECTORS=1 cargo nextest run --workspace --all-targets --locked -E 'test(hub_reconcile_served_apply_requires_direct) | test(hub_reconcile_match_served_vectors)'`.
Update `SHA256SUMS` after regeneration.
