# Public catalog discovery (`catalog.available`) v1

`available.json` records three deterministic served calls to the real
`ProjectsHandler` for `catalog.available`, the cached public Catalog discovery
read for Prefrontal (`knowhow` search) and `Direct`.

Each array entry has `case`, `op`, `request`, `principal`, and `reply`. `reply`
is the handler's decoded response object including its `{"result": ...}`
envelope. The enclosing file is compact per-entry JSON inside a pretty array
wrapper with a final LF. `SHA256SUMS` pins `README.md` and `available.json`.

The fixture store uses a fixed clock (`1798312800000` ms). Case order:

1. `not_ready`: called before any `/v1/browse` snapshot has been cached. Reply is
   `{"result":{"packages":[],"ready":false}}`: `revision`, `read_at_ms`, and
   `next` are omitted.
2. `ready_page_1`: after caching a browse snapshot containing first-party
   `@cortexkit` skills and flows (plus rows that this read never returns, such as
   non-first-party packages and non-project memory roles, though only
   `skill`/`flow` rows are requested here), requests
   `{"kinds":["skill","flow"],"limit":2}`. It shows `ready: true`, `revision`
   (64 lowercase hex), `read_at_ms`, `installed: true` on a pinned package and
   `installed: false` on an unpinned one, `title` present on one row and omitted
   (not null) on the row without a title, and `next` set to the last returned
   package's `name`.
3. `ready_page_2`: continues with `after` set to page 1's `next` and the same
   `kinds` and `limit`. It returns the remaining two packages with no `next`
   member, and the **same `revision`** because neither the cached packages nor
   the install pins changed between the two pages.

## Caller contract

- Admission: unscoped `reserved:prefrontal` and `Direct` only. Other principals
  and flow-scoped routes refuse `caller_forbidden`.
- Request: optional `kinds` (non-empty array of `skill`, `flow`, `persona`,
  `memory-profile`, `plugin`, `ability`), optional non-empty `after`,
  optional `limit` (`1..=200`, default `100`). Unknown fields or invalid values
  refuse `invalid_request`.
- `catalog.available` serves only root-installable rows with `first_party ==
  true` and `publisher == "@cortexkit"`, excluding `role` packages, admitting
  `memory-profile` rows only with `memory_role == "project"`, and admitting
  `ability` rows whose `platforms` (when present) include this computer's
  platform. `installed` is computed live from `catalog_install_pin` by package
  `name`.
- `revision` is deterministic SHA-256 over the snapshot `content_digest` plus
  `"\n"` and the sorted `(name, version)` pairs of `catalog_install_pin`. An
  unchanged hourly `304 Not Modified` refresh keeps `revision` identical; any
  change to cached package rows or install pins changes it.
- The read never makes an inline HTTP request. When `!ready` or the cache is at
  least one hour old, it triggers a non-blocking single-flight background
  refresh (with a 60-second in-process cooldown after an attempt) and still
  answers immediately from SQLite.
- **Unsigned discovery only.** `title` and `summary` are publisher-written
  text. They come from `/v1/browse`, are never trusted for installation, and
  must be shown to models as quoted data. Installation always resolves and
  verifies signed manifests, publisher certificates, and status feeds from
  scratch; `catalog_browse_*` tables are never read by install, review, trust,
  or permission paths.

## Regenerating

`README.md` must exist first. To intentionally re-record `available.json` and
`SHA256SUMS` from the real handler:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo nextest run --workspace --locked -E 'test(catalog_available_vectors_match_published_bytes)'
```

Without `ENTO_WRITE_SERVED_VECTORS=1`, the same test asserts byte equality with
the published files and `test_vector_sha256sums_match_samples` checks
`SHA256SUMS`.
