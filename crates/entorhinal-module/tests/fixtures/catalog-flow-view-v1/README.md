# Catalog compact flow views v1

These files record successful results of Basal's real
`catalog_consumer.check` handler. They are pretty-printed JSON with a final
newline. The `persona-cto-check` pair instead contains the complete request and
the reply's `result` envelope. All synthetic flow content is suitable for this
public repository. The keeper, board-tidy and remind-at packages are public
CortexKit source.

- `keeper-v1-initial.json`: the initial review of keeper package version 1.
- `keeper-v2-changed.json`: keeper version 2 (`2.0.0`) reviewed as an update over
  an installed version 1, including its approved wording and unchanged script.
- `extra-access.json`: web reads and a POST, a provider secret, a per-run model
  spend cap, a board write, and a non-waking digest.
- `template-parameter.json`: a separate parameterized template with web and
  board access. Provider secrets and template parameters cannot currently be
  admitted in one catalog package, so that part of extra access has its own
  real-handler reply rather than bypassing intake.
- `two-flows.json`: one check covering two persona-like flow packages, with two
  `flows` entries in request order.
- `oversize-omitted.json`: a flow whose typed `flow` value exceeds 16 KiB as
  canonical JSON. Its whole `flows` entry is omitted; `card_section` and
  `card_facts` remain present and no source text is truncated in the card.
- `persona-cto-check.request.json` and `persona-cto-check.reply.json`: one check
  for the published board-tidy 5.0.0 and remind-at 6.0.0 packages, both newly
  added. Board-tidy's 39,334-byte script makes its typed view exceed 16 KiB, so
  only remind-at has a `flows` entry.

The release generator writes unpacked package folders rather than archives. The
check reads the two published folders checked in under `packages/` (the
exact `flow.json` and `flow.js` bytes the release published) and authenticates
each rebuilt envelope against the published envelope's SHA-256. It then builds
deterministic ustar bytes with the same helper as the other catalog-consumer
harness packages. Consequently, the request's `archive_sha256` values identify
those harness archives, not an unavailable publisher-side tar file.

`SHA256SUMS` covers this README, all eight JSON vectors, and the four fixture
files under `packages/`. Verify it with:

```sh
(cd test-vectors/catalog-flow-view-v1 && shasum -a 256 -c SHA256SUMS)
```

The focused handler test compares fresh replies byte-for-byte with these files
and verifies their checksums:

```sh
cargo test --locked -p basal-module --lib catalog_flow_view_
```

To regenerate into a scratch directory, then review and copy the files here:

```sh
BASAL_RECORD_CATALOG_FLOW_VIEW_VECTORS=target/scratch/catalog-flow-view-v1 \
  cargo test --locked -p basal-module --lib catalog_flow_view_
```
