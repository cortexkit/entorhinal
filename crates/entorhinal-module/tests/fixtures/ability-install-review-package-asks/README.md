# Ability install review v1

The `ability-install-review-v1` tag preserves the samples for Install check 1.0.0.
These samples use Install check 1.1.0, which adds the `install_check` namespace.

The test packs the unchanged `ck.json` and inventoried member bytes from
`abilities/install-check/` into a deterministic ustar archive, then serves the
manifest and archive through an in-memory catalog route. The replies come from
Cerebellum's real `catalog_consumer.check` handler after binding as
`reserved:entorhinal`. No live catalog, install or browser is needed.

| File | What it shows |
| --- | --- |
| `check.request.json` | An install review request for the single root package `@cortexkit/ability-install-check` 1.1.0. |
| `check.reply.json` | A successful one-ability review for `https://example.com`, with its card text and review digest. |
| `check-widened.request.json` | A synthetic 1.1.1 build with `https://example.org` added to `ability.json` and the manifest inventory updated. |
| `check-widened.reply.json` | A successful review showing both sites and a different digest. Fonsos and Projects reports `review_changed` when the review no longer matches the one the person saw. `catalog_consumer.check` supplies the two reviews, not that outcome. |
| `README.md` | Capture provenance and instructions. |
| `SHA256SUMS` | SHA-256 of every other file in this directory, including final newlines. |

The `.request.json` and `.reply.json` files contain exact frame bodies without
the frame headers. The final newline is not sent on the wire. The plan ID and
the archive pins are fixture values; the pins address the bytes served by the
test catalog route.

## Check or regenerate

Run the drift test from the workspace root to re-derive both exchanges and
compare them byte-for-byte, including the checksum list:

```sh
cargo test --locked -p cerebellum --lib ability_catalog::check_tests::install_review_vectors::install_review_vectors_match_the_handler -- --exact
```

To deliberately update the samples, run the same command with
`CEREBELLUM_WRITE_ABILITY_INSTALL_REVIEW_VECTORS=1`, then run it without that
variable and review the wire diff. Verify a copied set with
`shasum -a 256 -c SHA256SUMS` from this directory.
