# Plugin review compact/v2 samples

These compact JSON files are replies captured from the real
`catalog_consumer::dispatch` handler by
`catalog_consumer::tests::review_v2`. Each sample includes the outer `result` or
`error` envelope. The in-process catalog peer serves signed package, connector,
and guide bytes; no connector code is run.

- `reviewed-zero.json`: a new reviewed plugin with explicit `reads` and
  `writes` counts, including zero writes.
- `from-server-resource.json`: a new `from_server` plugin whose exact,
  unnormalized MCP address is both the connector URL and OAuth resource. Action
  counts are absent because the server has not been contacted.
- `same-provider-resources.json`: two plugins on provider `mcp`, in request
  order, with distinct resources.
- `update-keeps-access.json`: an update where existing Alfonsos keep access,
  with a removed-action row. The test also checks an unchanged installed version and
  requires `rows: []`.
- `update-url.json`: an update to the exact server address. It has
  `keeps_access: false` and a `changed` row labelled `url` with both addresses.

Action `before` and `after` values contain only `risk`, `ask_first`, target kinds,
and, when the manifest has `words.to`, the short title derived from that phrase.
Changes limited to input schemas, HTTP shapes, or error-signal rules do not
create action rows.
- `connectorless.json`: a plugin containing only bundled skills or flows. Its
  checked fact has `connector: null` and empty needs, warnings, and choices.
  The test also checks that replacing an installed connector with this package
  adds a `removed` connector row; the reverse transition has an `added` row.
- `scopes-connector-dropped.json`: a pre-tag recording of an update to a plugin
  without a connector. The reply removes the previous connector, Google sign-in,
  and two scopes. See `SOURCE.txt` for provenance.
- `old-mode.json`: a request without `review`, byte-identical to
  `../catalog-consumer-plexus-check/plugin-check-linear.json`. The test also
  checks that unknown and non-string `review` values retain these bytes.
- `review-too-large.json`: the refusal for a compact reply exceeding 1 MiB of
  canonical JSON. The size test separately checks that exactly 1 MiB is
  accepted.
- `published-linear-with-picks.json` and `linear-with-picks.json`: offers of
  which agents may use Linear, for the server-listed MCP and reviewed
  Linear connectors respectively. Both offer typed `card_picks.sections`
  and leave `facts[].choices` empty. The published connector's need includes
  its MCP resource URL. The Service Connections checksum manifest for these
  two captures has SHA-256
  `9b9e8ab72f4e68fba5a20b7ac245d79a4bdb48a7012c6eaeacb59118ef676f0b`.

Every accepted compact/v2 check has one fact per requested plugin, including a
null connector for a package that adds no service connection. A refused check
keeps the existing refusal reply and has no `facts` member; each refusal already
names its package.

Regenerate the replies from the repository root:

```
PLEXUS_REGENERATE_PLUGIN_REVIEW_V2_REPLIES=1 cargo test --locked -p plexus-module --lib catalog_consumer::tests::review_v2::
```

Then run `shasum -a 256 README.md *.json > SHA256SUMS` in this directory.
