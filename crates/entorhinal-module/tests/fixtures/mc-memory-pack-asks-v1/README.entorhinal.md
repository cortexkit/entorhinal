# Magic Context memory-pack consumer-check replay

`exchanges.json`, `README.md`, and `SHA256SUMS` are copied byte for byte from the
Magic Context handoff folder
`/Users/ufukaltinok/Work/Projects/CortexKit-scratch/shared-mc-readers/mc-memory-pack-asks-v1-pretag/`.
The upstream README describes how Magic Context captured the fixtures.

| File | SHA-256 |
| --- | --- |
| `exchanges.json` | `ea9944b92151bf263c7babaf25b71f61ccda461d3575494f0697a2eb378e540e` |
| `README.md` | `c6af0b627ad87877e6e1203e7755465559f457a83e7d296f3da5ccd28eb4d02b` |
| `SHA256SUMS` | `82e07eea07c58e979b5e49219372fd15928927b154c5e4a739329df149bf5fdf` |

Run `shasum -a 256 -c SHA256SUMS` from this directory to verify the capture.

## Request comparison

Entorhinal prepares reviews through its signed test registry, while these
captures use Magic Context's in-memory packages. The registry serves the same
signed `1.1.0` release for all five replays; the recorded replies supply the
different consent decisions. Request bytes match after accounting for the
following differences. Every Entorhinal request also has the top-level
`params.accepts: ["picks.note", "picks.preselected"]`, which the captures
predate. Other field paths are relative to `params.packages[0]`.

| Exchanges | Field | Entorhinal | Magic Context capture |
| --- | --- | --- | --- |
| All except `update-added-task` | `archive_sha256` | `458d428b798151ba562730e308e1f1e19614a72df4eebf470fc481da402a2dea` | `2f98aaa8fdad2d1973bc7780c9031061710b5a314dfebc017ebfd38a0a91211b` |
| All except `update-added-task` | `manifest_sha256` | `bfad68f4962764eb95b438087b8abe1a5c2134bc5fc3038f87c4217f7a9ec353` | `6b643427b2ae892232616b55ebc300d023828cdb6f224d653bdd544ee0bcb05d` |
| `update-added-task` | `archive_sha256` | `458d428b798151ba562730e308e1f1e19614a72df4eebf470fc481da402a2dea` | `d7c3faa4e4017e15114de20294709c60fbd3a38921e82020084653fdd6fdbb73` |
| `update-added-task` | `manifest_sha256` | `bfad68f4962764eb95b438087b8abe1a5c2134bc5fc3038f87c4217f7a9ec353` | `b3db7d738068cda54b590ac949c79955d5e6127895a51881e25c952092007901` |
| All except `first-install` | `replaces.archive_sha256` | `0225ce93b61a94af3ad4873c9edf672b93e5e74692a2fce692aa623a8ec4ce6a` | `3f154d20a75db7a890d5e6d368c1b59e350ff906fae7534d880c6e4db621903a` |
| All except `first-install` | `replaces.manifest_sha256` | `6672bd453b913e94c16ce6474b9a4f68717f2f62c5b2512792ac39f855fd0595` | `619b27639559fa39245c67b80fac25aea6c62b1b4e255f5ccc5166759586e910` |
| All except `first-install` | `replaces.capabilities` | `[]` | Absent |
| All except `first-install` | `replaces.has_scripts` | `false` | Absent |
| All except `first-install` | `replaces.publisher_fingerprint` | `e59aba440dbdcfead40e3951057f266b2319ba945125a5d551c369b8daa2423d` | Absent |
| All except `first-install` | `replaces.range` | `"=1.0.0"` | Absent |
| All except `first-install` | `replaces.role` | `"project"` | Absent |
| All except `first-install` | `replaces.root` | `true` | Absent |
| All except `first-install` | `replaces.root_certified` | `false` | Absent |
| All except `first-install` | `replaces.trust` | `"first_contact"` | Absent |

Entorhinal sends the full held package entry in `replaces`; the captures
include only the five pin identity fields. In `replaces-mismatch`, Entorhinal's
lock still holds `1.0.0`, but the recorded consumer closure already has
`1.1.0`. In `first-install` there is no held pin and no `replaces` field in
either request. None of the five captures contains a `status: "present"`
dependency.
