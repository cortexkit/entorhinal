# Catalog hire wire samples

A Fonso is your long-lived AI partner.

`hire.json` records requests and replies from the served handler on a scratch
store. The fixture fixes the drawn Fonso id and replaces only the random
review ids with `review-<generated-N>` tokens, consistently across the requests
and replies. The cases cover the fleet install review, id reuse, create with
install, create using `install.persona` from an `already` reply, a changed
review, expiry, a non-persona root, a `catalog.card_status` reply with
`state: "approved"`, and preparing and creating a workspace head using
`workspace_id`.

`app-approval.json` records desktop approval of a review with picks (decline
and then approval) and a separate hire without picks on a fresh scratch store.
`refusals.json` records create-with-install requests that stop before creating
a Fonso. The fixture normalizes the generated review ids and the existing
project head's id in the placement conflict reply.

`create-role-shape-refusals.json` records plain `agent.create` refusals from
the reserved `prefrontal` module principal, without an install review. Its
three cases show a role/id combination mismatch, a malformed project id, and a
malformed workspace id.
Each detail reports the role, whether each id was supplied, and the reason.
The `invalid_role_shape` case in `refusals.json` also carries this detail;
readers pinned to its earlier digest must update their pin.

`retry-refusals.json` records an identical create retry after the target write
committed but the Fonso write failed. The retry refuses if the persona was
removed or changed versions. `new-root-reviews.json` records target reviews for
skill, flow and persona roots. Project memory profile admission is recorded
with the project reset samples in `catalog-remove-v1/`.

`lifted-dependency.json` records both hire and add reviews for a new persona
that upgrades a held flow from `1.0.0` to `1.0.1`. The update lists the lifted
flow and the Fonso already using it. The sample normalizes generated handles
and the review digests that bind randomly allocated install identities.

`catalog-install-tool.json` records preparation, the pending card, approval and
the `already` replies from the fleet proposal tool. `catalog-install-no-question.json`
records installing a package certified by the CortexKit root without opening a card.
`tool-catalog.json` records the tool description and catalog digest for the
fleet proposal tool.

To regenerate the samples from the worktree root:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_hire catalog_install_tool catalog_install_target_reviews_admit
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- create_role_detail_served_vectors
(cd test-vectors/catalog-hire-v1 && shasum -a 256 *.json > SHA256SUMS)
```

Install-card and review section labels name consumer modules by their plain
display names from the daemon's `catalog.list` entry (Rule 2), falling back to
the module id when a module advertises none. `review_digest` covers those
labels, so digests recorded before the display names landed no longer match an
unchanged install.
