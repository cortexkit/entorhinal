# Standalone hub leave v1

`standalone-leave.json` records the Entorhinal management handler used by
unscoped local `reserved:callosum`. The sequence covers previewing a standalone
unapplied join, reserving it, and withdrawing it only after the bus serves the
original hub. Generated join and reservation IDs are checked and replaced by
stable sample IDs throughout the sequence.

The recording also covers a join that is not yet identified, a non-standalone
origin, a changed join on the same target, a vault that already adopted the
target fleet, abort-before-prepare, a reservation that persists after reopening
the store, and safe retries of prepare and finalize. Aborting a prepared leave
does not release an earlier committed hub move hold. A finalized leave cannot
be aborted.

`target-unreachable.json` and `hub-not-ready.json` replay the Entorhinal calls
from Connected Devices' [recorded requests](../../crates/entorhinal-module/tests/fixtures/hub-leave-v1/callosum-cases.json).
A named but unreachable target can be canceled without a
`fleet_id`. When the bus names no hub, preview refuses before confirmation.

Regenerate with `ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- hub_leave`.
Verify with `sha256sum -c SHA256SUMS` from this directory.
