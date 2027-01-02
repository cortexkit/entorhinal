# Catalog removal wire samples

A Fonso is your long-lived AI partner.

`fleet.json` records preview and confirmation against two computers. The write
is blocked while a computer runs a build that cannot apply fleet removals. A use
report racing removal makes confirmation stale; fresh confirmation removes the
persona and its use on both computers.

`preview-link.json` records refusals when the hub log is unreachable or the
computer is still joining or moving hubs. Once the hub is ready and the local
copy can catch up, the same request returns a removal plan.

`project-resets.json` records a project memory profile's install review, the
refusals for base and Fonso roots, and removal previews that either reset to the
domain's signed default pack or leave the project unset. A pack used as a
domain default blocks preview and makes earlier confirmation stale. An installed
base profile used by the replacement default keeps its version and installation
identifier. The fixture
fixes the starting packages' installation identifiers and replaces the random
review id with `review-<project-profile>`.

To regenerate these handler samples from the worktree root:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_remove_from_all
(cd test-vectors/catalog-remove-v1 && shasum -a 256 *.json > SHA256SUMS)
```

Install-card and review section labels name consumer modules by their plain
display names from the daemon's `catalog.list` entry (Rule 2), falling back to
the module id when a module advertises none. `review_digest` covers those
labels, so digests recorded before the display names landed no longer match an
unchanged install.
