# Catalog updates from a paired phone

`served.json` captures a paired phone previewing, reviewing and approving an
update of the third-party `@example/hello-skill` from 1.0.0 to 2.0.0. The
preview does not prompt, and the approval confirms on the same phone route.
Only the randomly assigned review ID is normalized; the digests are unchanged.

To compare, run `cargo test --workspace --all-targets --locked -- catalog_update_phone_review_vectors`
from the worktree root. To regenerate, set `ENTO_WRITE_SERVED_VECTORS=1` for the
same command, then run `shasum -a 256 README.md served.json > SHA256SUMS` inside
this directory.
