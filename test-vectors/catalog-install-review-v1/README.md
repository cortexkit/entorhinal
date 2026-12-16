# Compact catalog install reviews

`compact-flow.json` captures the real `catalog.install_target_set` handler:
an initial keeper review, Approve returning `review_changed` after keeper
2.0.0 appears, and reviews with extra access rows, template parameters, two
checked flows, and an oversize flow whose structured entry is omitted. The
consumer replies are Basal's recorded `catalog_consumer.check` answers,
vendored byte-identical under
`crates/entorhinal-module/tests/fixtures/catalog-flow-view-v1/` from Basal
tag `catalog-flow-view-v2.3` at commit `448141f7` (provenance in `SOURCE.txt`
there); the test feeds each reply verbatim as the fake consumer's reply and
pins every section `value` to the recorded `card_section`.

The keeper cases install `@cortexkit/flow-memory-keeper-list` without naming
a version: the initial review resolves 1.0.0, and approving after 2.0.0 is
served returns `review_changed`. Keeper reviews carry `first_party: true`
under the test trust root. The two-flows review covers two packages, so its
section has no structured `flow`; the oversize review's flow entry exceeds
16 KiB, so the consumer omits the whole entry and the section has no `flow`
either.

`persona-review.json` records persona reviews with a parent being added,
a three-level chain with shared flow authorship, and a flow dependency that
no persona lists. It also covers a mixed review with one added flow and two
present flows, Approve returning `review_changed` after another install adds
the parent flows, fallback when a flow entry is missing, a review with only
present flows, and Automations refusing a present flow whose bytes differ.
The two-flow check uses the vendored v1 Basal answer verbatim when both flows
are added. The mixed and present-only checks use the vendored v1.1 Basal
answers verbatim (`persona-mixed.json` and `all-present.json` under
`crates/entorhinal-module/tests/fixtures/catalog-flow-view-v1.1/` from Basal
tag `catalog-flow-view-v2.3` at commit `448141f7`); the mixed section `value`
is Automations' real `card_section`, pinned byte for byte. The refusal case
feeds `present-bytes-refused.json` verbatim and surfaces the existing
`consumer_refused` path. For cases with no recorded counterpart (the chain,
the dependency-only review, the incomplete fallback, and the all-added
predecessor of the mixed review), the stand-in models the review check
protocol: it returns the recorded structured view without consent text or
facts for the present package. The persona packages are signed using
TEST-ONLY root-certified publisher fixtures.

`persona-present-base.json` records the `catalog_consumer.check` request and
the resulting v2 install review for a code persona extending an already
installed base. The base was installed as another persona's dependency. The
request sends one added child and the base as `status: "present"`, with the
same verified pin as when it was installed; the installed sibling is not
sent. The existing persona stand-in verifies the archive bytes and supplies
the child's review text. The capture normalizes the connection reference,
review ID, and v2 review digest, which binds randomly allocated identities
for the already-installed pins. The package payloads are not normalized.

`phone-third-party-review.json` records a paired phone reviewing and approving
`@example/hello-skill`. The review omits `publisher.first_party` because the
signing key is not CortexKit-root-certified. The approval sends the review
digest from the first reply and confirms on the same phone route.

`subject-titles.json` records reviews with a titled subject, an untitled subject,
and a titled persona from `@example`. A title is only on the review subject, not
on the persona's nested package entries.

The compact review captures normalize randomly assigned review IDs, not the
review digests.
Run the filtered tests below without `ENTO_WRITE_SERVED_VECTORS` to compare
the captures with the handler. To regenerate from the worktree root:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_install_compact_flow_review_vectors
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_install_persona_review_vectors
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_install_persona_present_dependency_vectors
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_install_phone_third_party_review_vectors
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_review_v2_and_legacy_package_title_samples
(cd test-vectors/catalog-install-review-v1 && shasum -a 256 README.md *.json > SHA256SUMS)
```
