# Split hub history reconciliation (v1)

`unadvertised.json` records a Direct apply against an open incident when the
running Callosum does not advertise `permission-recovery/v1`. The test using
this vector also checks that the refusal never shows an operator presence prompt.

`report.json` records a Direct preview of a shorter surviving hub log. The
preview binds the permission witnesses to its digest and includes the separate
status reported by Callosum.

Regenerate with `ENTO_WRITE_SERVED_VECTORS=1 cargo nextest run --workspace --all-targets --locked -E 'test(hub_reconcile_served_apply_requires_direct) | test(hub_reconcile_report_served_vector_binds_witnesses)'`.
Update `SHA256SUMS` after regeneration.
