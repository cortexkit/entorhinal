# Automations: no new asks on a flow update

These exchanges use `catalog_consumer.check` replies from Automations (Basal),
tag `catalog-flow-view-v2.4`, commit `d0e6ba9b244d67b8cb416be563c396ce93208274`.
The [vendored inputs](../../crates/entorhinal-module/tests/fixtures/catalog-flow-asks-v1/)
match the tagged files byte for byte:

| Basal source under `test-vectors/` | File SHA-256 | Folder `SHA256SUMS` SHA-256 |
| --- | --- | --- |
| `catalog-flow-view-v2/update-empty.json` | `7d87b449afa7dd555f4cb1a06ed8e475715c01d987c50b315eeadc73253e9299` | `a24b9238465499dbcf3b9d1329afe587dc70e6a8e95a0436abb7076965cc5281` |
| `catalog-flow-view-v1/keeper-v2-changed.json` | `f29a313138f08480933902da82113518a47f8c72bce093540986d46e8d0a38cf` | `e2b33a7f0c9ad9dcf9c61690fc3a1eff3df76cfa72736e5d4da6112804b09ff3` |

Each exchange includes the app request and outer `reply_bytes`. In the two
recording tests, `with-asks` uses the recording; `without-asks` removes only
the recorded `asks: false` field. Both give byte-identical app replies.

- `update-empty.json`: Paired-phone `catalog.review_prepare` and
  `catalog.review_get` for `@example/flow-watch@2.0.0` over 1.0.0. The v2 flow
  row's `asks: false` is not shown or saved, and only the recorded variant
  marks the release as having no new asks. Both show the same verified
  `flow.update.access` comparison. The replacement prepare holds the
  connection reference fixed. As in the [earlier v2 vectors](../catalog-review-v2/),
  placeholders replace the fresh `review_id` and `source_ref` values used to
  fetch the review and its script. Each variant numbers its own handles; the
  replaced review ID is written as `<previous-review-id>` in the second prepare
  request. The test compares the actual review digests before replacing them
  for publication, since they bind a randomly allocated installation identity.
- `keeper-v2-changed.json`: Legacy `catalog.install_target_set` review for
  `@cortexkit/flow-memory-keeper-list@2.0.0` on the local operator route. Only
  the freshly minted review ID is replaced. The package's `card_facts` row
  keeps its other fields in the saved proof, but `asks` does not reach that
  proof or the Approvals consent request. This recording does not produce a
  `catalog.review_get` reply: v2 prepare refuses the inline legacy flow script
  with `consumer_unavailable` and `detail.reason: "review_v2_unsupported"`
  before reading `card_facts`, with or without `asks`.
- `access.json`: Local prepare and get for the same flow. `unchanged` uses
  the recorded comparison. `wider`, `clear` and `unchecked` use synthetic
  variants of the consumer reply. The examples include a future growth kind,
  a data reset without additional permissions and a missing comparison.
  Only an update has an access comparison. If it is absent on an update,
  the app cannot verify access and must not enable Update. `wider` is true
  exactly when `growth` is not empty. `clears_values` means the first run
  after the update clears the automation's stored data, not its settings.

Regenerate with
`ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_flow_asks catalog_flow_access`,
then run `shasum -a 256 README.md *.json > SHA256SUMS` from this folder.
