# grant-revoke/v1 confirmation samples

These are the exact JSON bodies published to
`ck.{acct}.event.entorhinal.grant_revoke_applied.v1.cingulate` by the durable
reader, as captured by its stand-in bus. A revoke at `1500000` overrides an
in-place grant refresh at the same time (`served-revoked`). Redelivery observes
the revoked row (`served-not-found`). The same late revoke leaves a later grant
intact (`served-kept-regranted`).

Regenerate from the worktree root:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- grant_revoke_workspace_confirmations_match_served_vectors
(cd test-vectors/grant-revoke-v1 && shasum -a 256 README.md *.json > SHA256SUMS)
```
