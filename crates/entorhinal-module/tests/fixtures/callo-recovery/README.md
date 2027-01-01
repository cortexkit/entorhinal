# Callosum permission recovery cases

These are Callosum's signed-bodies, publication and receipts v1 recordings
from `crates/fed-module/tests/fixtures` on its `permission-recovery-1229`
branch. The files came from the owner-provided export
`CortexKit-scratch/shared-ento-readers/callo-recovery`. Each
subdirectory contains the unchanged `cases.json` and `SHA256SUMS` from Callosum.
Check a directory with `shasum -a 256 -c SHA256SUMS`.

Callosum generated the cases against a scripted peer. Reply wrappers vary
among sets; refusal messages and cursor/revision values are illustrative.
The signed-bodies set is the refreshed recording at the agreed 15,872-byte
envelope limit. Its lengths are scripted, not measurements of signed envelopes.
Witness verification reports missing pages as partial and never treats a
mismatched digest as verified. A conflicting read returns `not_ready`.
