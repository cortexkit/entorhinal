# Catalog release v1

These are management replies recorded from the asynchronous handlers with a
fake operator confirmer, vault and registry. `preview.json` lists three checked
packages in name order, independent of their folder names. Its `release_digest`
is the lowercase SHA-256 of the `packages` array serialized with the JSON
Canonicalization Scheme (RFC 8785).

`publish.json` shows the first reply and an identical retry. The registry creates
one version, refuses another upload, and returns an authenticated identical
version for the third. The retry uploads only the refused package, keeping the
other outcomes unchanged and using the first call's signatures and approval.

Regenerate the samples with
`ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- publish_release_partial_upload_resumes_and_records_served_vectors`
and refresh `SHA256SUMS` after inspecting any wire changes.
