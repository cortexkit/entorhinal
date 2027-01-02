# Installed catalog packages v1

A Fonso is your long-lived AI partner.

These samples embed real `catalog.installed {}` management replies on app
and local operator routes. `empty.json` uses a fresh store. `mixed.json` contains a
flow used by two live Fonsos, a project memory profile used by two projects,
and a locked base profile used by this computer. The handler emits sorted,
deduplicated IDs, ignores departed computers and omits kind-default uses.
`r4.json` also shows the publisher badge when the certified package matches
the exact locked identity. A missing `publisher.first_party` means the store
has no matching certification; consumers must treat it as not first-party.

`readiness.json` records a pin with no local generation, a fresh install waiting
on one consumer, a pinned update being prepared (no acknowledgements yet), an
update ready while the old archive is still active, an unrelated package added
to a ready generation, an active persona with a skipped flow, and a pending
removal. `watch.json` records the initial cursor, a ready generation notice and
a notice for a `used_by` change. The historical `empty.json`, `mixed.json` and
`r4.json` keep their original bytes; the latter two comparisons omit the newly
added readiness fields.

`uses-behind.json` records an installed inventory and its watch across a hub
disconnect and reconnect, with no change to the packages or their uses. The
disconnected read adds `uses_behind: true`. The watch sends a cursor-only notice
when this flag appears and another when it clears.

`approval-here.json` records a selected third-party persona that requires the
board-tidy flow (`@example/persona-cto` → `@example/flow-board-tidy`). Initially
both need approval; then the parent is approved but the dependency still needs
approval. After the local review is applied, neither has an approval marker.
Selecting a later version of the persona on the phone marks the new release
as needing approval again, without changing approval of its dependency.
The older samples retain their original bytes by omitting the new marker.

`structure.json` records an explicit root, a dependency only, and an explicit
root that another root also requires. `required_by` reports sorted direct
parents from a local generation that exactly matches the fleet selection, not
transitive roots. The first read has a selection but no matching generation.
On a new build, a pinned row with neither `selected` nor `required_by` means
its dependency graph isn't known yet on this computer. The later reads show
the graph disappearing after an update changes the selection, then returning
for the new selected version once its generation is ready. The old active
copy beside that version carries neither member. The earlier samples keep
their original bytes without these two members.

`memory-profiles.json` records the same inventory on the local app route and a
daemon-stamped paired phone route. It shows a project pack that serves one
domain and declares it in `default_for`, a base pack with no `serves` in its
manifest, a Fonso pack with explicit `serves: []`, and a pack whose exact
manifest is missing even though a later version is held. Only rows with a
verified local manifest include `memory_profile`, with the manifest's role,
`serves`, `default_for` and summary.

`titles.json` records the paired app and phone inventory with a titled flow, a flow
whose installed version's manifest has no title, and one whose manifest isn't available on this computer
even though a later version's titled manifest is held.

`many-packages.json` exercises large Catalog pages with 300 packages of varied kinds, scopes,
titles and profile summaries, roots and dependencies, Fonso and project uses, approval, waiting and failure.
No row has an update offer or automatic-update marker; see `update-available.json`,
`update-check.json` and `../catalog-auto-updates-v1/inventory.json`. The reply has no withdrawal marker.

`update-available.json` records an inventory before discovery, then the offers
from an hourly poll of a signed test registry:

| Row | Update after the poll |
| --- | --- |
| `@cortexkit/maintained` | Root-certified newer release; no approval marker |
| `@example/maintained` | Newer release needs local approval; later the offer changes, then disappears when its listing is unreadable |
| `@example/approved-update` | The computer already approved the exact newer release |
| `@example/locked-conflict` | No offer; another root pins the shared dependency to the older version |
| `@example/available-fallback` | Offers `2.0.0` instead of withdrawn `3.0.0` |
| `@example/shared-dependency` | No offer; the package is not a root |
| `@example/brings-dependency` | Newer release resolves with a dependency not yet in the lock |

The recorded watch sends cursor notices as offers appear, change and disappear.
The sample's rows and bytes are unchanged; it predates the top-level check status.

`update-check.json` records an inventory before any check, then a completed
manual check with an offer. Another app joins the running check and later sees
the recent result. The phone watch sees the check finish, and a phone route with
a Fonso claim is refused. Adding a root makes the previous check incomplete
without adding a failure. The worker checks the new root when the ten-minute
floor expires, and the next inventory is complete with no offers. A later hourly
check keeps an unaffected offer and reports an unreachable dependency listing,
an invalid signature, a root whose versions exceed the search bound, and a
scope without a registry mapping or default.
An absent `update` does not mean up to date unless `updates.complete` is true.

`prefrontal.json` records the same inventory on the `reserved:prefrontal` route that
Prefrontal reads on its configuration page. The install lock holds an active flow
and an active persona on this computer, plus a flow update still waiting on its
consumers (with `waiting_for`); the second record shows the same read after the
waiting update activates. Prefrontal counts only rows with `here: "active"`. It
reuses the readiness fixture setup.

`github-row.json` records a GitHub-pinned skill next to two signed packages,
all active on this computer. The GitHub row is flat: `name` is
`github:<owner>/<repo>#<skill>`, `version` is the full commit, and `source`,
`repository`, `skill` and `content_sha256` identify the content. It has no
`publisher` and no `manifest_sha256`. Its identity matches the installed row in
`catalog-github-skills-v1/install.json`, and the generator checks that the two
rows agree apart from local readiness fields and `used_by`.

`pending-error.json` records why a package update isn't ready on this computer.
The top-level `pending_error` member has `code` and optional `module_id` and
`package` (`name@version`). It is
present only while this computer's last attempt to build its install set
failed, and absent (never `null`) once a build succeeds. `code` is the same
code `catalog.install_status` reports as `pending_error.code`. `module_id` is
the module that uses these packages and caused the failure; it may be absent
even when `pending_error` is present, for example just after Entorhinal
restarts, until the next attempt names it. The computer retries by itself every
15 seconds and whenever the selected packages, its modules or the module list
change, so `pending_error` clears without anyone acting once the cause is gone.
`catalog.installed_watch` frames don't carry the member: the watch sends a
frame when it appears or clears, and the reader re-reads `catalog.installed`
to get it. The first two records are `catalog.installed` and `catalog.install_status`
reads while a flow update waits and `basal` doesn't answer its check. The next
inventory read is after a successful build, where the update waits for `basal`
to take it.
The watch record shows the frame before the failure, the frame when it
appears and the frame when it clears. The fixture records the install worker's
failure directly rather than running a module. This sample keeps every
current reply member.

What each code means for the person:

| `code` | Meaning |
| --- | --- |
| `consumer_unavailable` | A module that uses these packages didn't answer its check. |
| `consumer_refused` | A module refused the new package set. |
| `registry_timeout` | The package server didn't answer in time. |
| `consumer_contract_violation` | A module answered its check with a reply this computer couldn't use. |
| `publisher_trust_required` | This computer hasn't approved the publisher of a third-party package yet. |
| `plan_stale` | The package set changed while this computer was preparing it; the next attempt uses the new set. |

A module that should check packages but doesn't offer that check
(`role_not_provided`), and a module that couldn't read the package files during
its check (`catalog_unavailable`), both show up as `consumer_unavailable`, with
that module in `module_id`. Other codes are possible; show an unknown code as it is.

The older fixtures use fixed identities and write the local lock, generation,
use index and manifest blobs directly. The approval fixture uses signed releases
from an in-process test registry. No external registry is needed.

From the repository root, generate and verify the samples with serialized Cargo
commands:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_installed_approval_here_vectors
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_installed_records_match_published_files
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_installed_many_packages_vectors
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_installed_update_check_manual_vectors
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_installed_watch_notices_when_the_local_copy_goes_behind_and_recovers
cargo test --workspace --all-targets --locked -- catalog_installed_approval_here_vectors
cargo test --workspace --all-targets --locked -- catalog_installed_records_match_published_files
cargo test --workspace --all-targets --locked -- catalog_installed_many_packages_vectors
cargo test --workspace --all-targets --locked -- catalog_installed_update_check_manual_vectors
cargo test --workspace --all-targets --locked -- catalog_installed_watch_notices_when_the_local_copy_goes_behind_and_recovers
cargo test --workspace --all-targets --locked -- test_vector_sha256sums_match_samples
```

The first five runs write the samples. Refresh `SHA256SUMS` with
`(cd test-vectors/catalog-installed-v1 && shasum -a 256 README.md *.json > SHA256SUMS)`.
The next five runs compare the real handler replies with the published samples.
The last verifies the hashes.
