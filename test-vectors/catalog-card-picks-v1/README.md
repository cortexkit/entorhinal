# Catalog install-card picks v1 served samples

A Fonso is your long-lived AI partner.

`records.json` is recorded by `catalog_card_picks_served_vectors_match_published_files`
using the real catalog install tool and `catalog.card_status` handler with a scratch
store and an in-tree Cingulate. The test uses Prefrontal's vendored `card-picks.json`
for the picks, digest, valid and invalid selections, and approved status before
The scratch registry uses a fixed signed fixture package instead of the pack's
real name and its consumer facts pass through unchanged.

`records.json` is historical: it captures the retired per-Fonso install path,
whose card target label, title and prompt carried a raw `plan:…` id. No live
test records that path any more, so this file is pinned as-is and is never
regenerated. The live Fonso `catalog_install` card names its target
`<name>@<version>`; current captures live in `applies-to.json` and
`install-card-with-picks.json` below.

- `card_request`: the request params captured at Cingulate, including the original
  picks, digest and `require_presence`.
- `approved`: a verified settlement returned by Cingulate and the install tool's
  reply bytes.
- `pick_invalid`, `presence_required`: requester settlements injected to bypass
  Cingulate's answer checks, and the resulting Entorhinal refusals. Neither
  settlement installs a package.
- `prefrontal`, `basal`: `catalog.card_status` request and reply bytes for the same
  approved card. Only the Prefrontal reply carries `picks_digest` and `selections`.
- `prefrontal_expired`, `prefrontal_declined`, `prefrontal_pending`: status replies
  carry the original stored `picks_digest` and omit `selections`. The expired case
  uses a settlement whose digest does not match the card.

Regenerate from the repository root:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_card_picks_served_vectors_match_published_files
(cd test-vectors/catalog-card-picks-v1 && shasum -a 256 README.md records.json > SHA256SUMS)
```

## Fleet install proposal

Regenerate the added sample and the checksums from the repository root:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_install_tool_card_applies_to_requires_cingulate_capability
(cd test-vectors/catalog-card-picks-v1 && shasum -a 256 README.md records.json applies-to.json install-card-with-picks.json > SHA256SUMS)
```

## Live install card with picks

`install-card-with-picks.json` captures the `consent.request` bytes for the
live Fonso `catalog_install` card as Cingulate receives it, with install-card
picks offered by the consumer and answered with presence. The fixture zeroes
the random `connect_ref` for reproducibility, as with `applies-to.json`.
Recorded by `catalog_install_consent_card_names_package_and_consumers`, which
also fails if a card builder shows a raw `plan:` or `generation:` id in the
title, prompt, target label or facts. Regenerate it with
`ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked --
catalog_install_consent_card_names_package_and_consumers`, then update
`SHA256SUMS` with the command above.

Install-card and review section labels name consumer modules by their plain
display names from the daemon's `catalog.list` entry (Rule 2), falling back to
the module id. `review_digest` values cover those labels, so digests recorded
before the display names landed no longer match an unchanged install.
Regenerate the added sample and the checksums from the repository root:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_install_tool_card_applies_to_requires_cingulate_capability
(cd test-vectors/catalog-card-picks-v1 && shasum -a 256 README.md records.json applies-to.json > SHA256SUMS)
```

`SHA256SUMS` pins the generated records and this README.
