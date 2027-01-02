# Approval card words, v1

`cards/` records the `consent.request` method and parameters for workspace
creation, project registration, and catalog installation. Each `-legacy`
sample is the request without Approvals' `card-words/v1` capability. The
registration samples cover the ordinary and checked choices, with and
without the folder approval sentence. Registration always has one folder.

`catalog-install-picks` shows a consumer section and pick labels from Service
Connections (`plexus`). The option labels have no words from the consumer and
stay as written. `catalog-install-consumer-words-missing` has the same picks
but shows the whole card in English. `catalog-install-multiple-kinds` shows
the one approved wording change: the localized filing labels the section
`Service Connections · Plugins · Skills`. An English-only filing of the
same plan keeps `Plugins, Skills (Service Connections)`.

`plexus-install-checks.json` contains the three Service Connections replies
from `install_checks` in its card-words interoperability recording. Their
phrases are not ours. `causes.json` and `en-phrases.ftl` contain only the new
Entorhinal phrases and their English text, for the shared translation list.

To regenerate and verify the filing samples:

```sh
UPDATE_CARD_WORDS_VECTORS=1 cargo test --workspace --all-targets --locked -- consent_card_words_served_vectors_record_the_whole_filing
cargo test --workspace --all-targets --locked -- consent_card_words
(cd test-vectors/card-words-v1 && shasum -a 256 README.md causes.json en-phrases.ftl plexus-install-checks.json cards/*.json > SHA256SUMS)
```
