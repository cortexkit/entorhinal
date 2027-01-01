# Automations' recorded template update wording

Automations (`basal`, the flow consumer) recorded both `catalog_consumer.check`
replies in its internal handoff bundle
`CortexKit-scratch/shared-basal-readers/catalog-flow-template-text-v1-pretag2/`.
The bundle's `SHA256SUMS` was checked before copying; the unchanged replies are
included here so the tests don't need access to the bundle. Their hashes are:

```text
c56b8edaf47cb3ef4b54528517617fdc4dc97f07cead468170b03a0d7447c59d  growth-text-only.json
ad91c3a1515c304ac8c96bc614ce341239a8013e8445224efb4be0169774ebb9  with-template-text.json
```

`catalog_flow_asks_template_recorded_reviews` replays the complete replies and
records how the reviews serve the template access changes with and without text.
