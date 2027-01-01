# Automations' recorded template update phrases

Automations (`basal`, the flow consumer) recorded both `catalog_consumer.check`
replies in its internal handoff bundle
`CortexKit-scratch/shared-basal-readers/catalog-flow-template-words-v1-pretag/`.
The bundle's `SHA256SUMS` was checked before copying; the unchanged replies are
included here so the tests don't need access to the bundle. Their hashes are:

```text
7b5bd6fb965056b546d5ef6ed7dfe80ed337adc922b849a3b80f401b45486591  with-template-words.json
da34b90430b1dabd7ac468a881cbdb1ab27386683a1660c2020b47be3649a5d7  without-template-words.json
```

`catalog_flow_asks_template_recorded_reviews` replays the complete replies and
records how the reviews serve the template access changes with and without phrases.
