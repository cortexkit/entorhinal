# Catalog hire wire samples

`hire.json` records requests and replies from the served handler on a scratch
store. The fixture fixes the drawn Alfonso id and replaces only the random
review ids with `review-<generated-N>` tokens, consistently across the requests
and replies. The cases cover prepare, id reuse, an id already in use, create
with install, a changed review, expiry, an uncovered publisher, a non-persona
root, and the approved hire review's card status.

`app-approval.json` records desktop approval of a review with picks (decline
and then approval) and a separate hire without picks on a fresh scratch store.
`refusals.json` records create-with-install requests that stop before creating
an Alfonso. The fixture normalizes the generated review ids and the existing
project head's id in the placement conflict reply.

To regenerate the samples from the worktree root:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_hire
(cd test-vectors/catalog-hire-v1 && shasum -a 256 *.json > SHA256SUMS)
```
