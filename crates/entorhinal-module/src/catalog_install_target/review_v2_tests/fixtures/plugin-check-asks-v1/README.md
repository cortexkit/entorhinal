# Plugin check replies with `asks`

Source: `plugin-check-asks-v1.1-pretag/` from Service Connections, staged at
`/Users/ufukaltinok/Work/Projects/CortexKit-scratch/shared-ento-readers/plugin-check-asks-v1.1-pretag/`.
The staged `SHA256SUMS` has SHA-256
`37b27b3f257f745872c0e40118dc1beef5234e276252684561f37884272cb41d`.
The checked-in `SHA256SUMS` describes the source files, including its original
README; this local README adds the provenance above.

These are raw `catalog_consumer.check` replies from the real handler in
`check_asks_samples_match_the_real_handler`. The test peer serves pinned package
bytes; it does not contact the connector servers.

This recording supersedes `plugin-check-asks-v1`. Of the six reply files,
only `skills-only-update.json` changes: with no connector in either version,
there are no grants to remove, so `keeps_access` is now `true`. `asks` is unchanged.

| Sample | Checked change | Fact's `asks` |
| --- | --- | --- |
| `keeps-access.json` | Update drops an OAuth scope and keeps existing access. | `false` |
| `widens-scopes.json` | Update adds the Gmail compose scope. | Absent |
| `changes-tool-exception.json` | Update changes `search_issues` to ask first. | Absent |
| `removes-connector.json` | Update removes an installed connector. | Absent |
| `first-install.json` | First install of the Google Mail plugin. | Absent |
| `skills-only-update.json` | Neither version of the Notes plugin has a connector. | `false` |

`asks` is a sibling of `update` only in the raw check fact. Agents and Projects
strips it before review and hashing; `plugin-review-v3.2/skills-only-update.json`
shows the reader's version of the reply.

Regenerate from the repository root:

```sh
PLEXUS_REGENERATE_PLUGIN_CHECK_ASKS_V1_1_REPLIES=1 cargo test --locked -p plexus-module --lib catalog_consumer::tests::review_v2::check_asks_samples_match_the_real_handler -- --exact
(cd crates/plexus-module/tests/fixtures/plugin-check-asks-v1.1 && shasum -a 256 README.md *.json > SHA256SUMS)
```
