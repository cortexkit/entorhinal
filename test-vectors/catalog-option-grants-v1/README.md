# Signed permissions in install reviews (v1)

A consumer can put a `grant` on a pick section of an install review: which
Fonso stands behind each option, and what it would be allowed. The asking
device signs the permissions of the ticked options and sends them with the
apply, so the person verifies once for the install and the permissions.

These files are the recorded replies of the Agents and Projects handler. Each
record has `case`, `request_bytes`, `outcome` (`response` or `error`) and
`reply_bytes`. Review ids are replaced by `<review-N>`, numbered per file in
the order they appear; everything else is byte for byte. The consumer is a
stand-in for Service Connections (`plexus`). The test clock reads 100 ms, the
device keys are test keys, and the signatures are real P-256 signatures.

- `review.json`: a review with `picks.sections[].grant` in two sections, read
  with `accepts: ["picks.grant"]`. An app that doesn't list the feature gets
  `review_requires_newer_app`.
- `picked-grants.json`: `catalog.review_picked_grants` for three ticked Fonsos,
  for no ticks (`grants: []`), and with a module that accepts no signature over
  a list (`signatureList: false`). The grants come in the order of the sections
  and of each grant's `records`. `record_b64url` and `payload_b64url` hold the
  exact bytes to sign and to send.
- `apply.json`: `grant_containers_mismatch` for a missing container, an apply
  from a phone with one container and its replay under the same `request_key`,
  an apply from a computer with one signature over a list of three, and
  `review_changed` after the consumer offered another permission. Its `detail`
  is the new review, with new grant ids.
- `card-status.json`: what consumers then read from `catalog.card_status`. Only
  the module that offered the picks gets `grant_containers`. In
  `earlier-container-stays`, Approvals already had the first permission from
  another device, so its container took the place of the one sent. In
  `publish-pending`, Approvals couldn't be reached after the install: the
  permissions are saved and `grant_publish_pending` is `true`. Both members are
  absent if the person allowed nothing.

Verify or regenerate from the worktree root (setting
`ENTO_WRITE_SERVED_VECTORS=1` writes the samples), then update `SHA256SUMS`:

```sh
cargo test --workspace --all-targets --locked -- option_grant_served_vectors
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- option_grant_served_vectors
```
