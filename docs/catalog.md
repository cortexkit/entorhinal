# Package catalog storage

A Fonso is your long-lived AI partner.

`ck-packages` is another argv0 face of `ck-entorhinal`, like `ck-projects` and
`ck-agents`. Placement must provide the `ck-packages` link to expose `ck packages`.
The face isn't named `catalog` because `ck catalog` is the daemon's own command,
which lists the modules registered on the wire.
The module configures registry trust, verifies packages and registry key statements,
ingests status feeds, and holds local publisher grants. The core store also holds
shared Fonso pins and local plans/generations. Fonso tools prepare verified skill,
flow and persona closures, obtain user consent and stage generations for consumer
prefetch and core's activation acknowledgement. Background status polling protects
held skill and flow generations. Fonso moves carry pinned package bytes through entorhinal's own
`agent-data/v1` participant. Direct operators can publish packages; publishing
remains unavailable until the vault's signing key is provisioned. Core serves
flows, and Prefrontal serves personas. Standalone Fonso memory-profile installs
are not supported.

The catalog recognizes `skill`, `flow`, `persona`, `memory-profile`, `role`,
`plugin`, `ability`, and `theme` packages. An ability lists its Wasm module, its
`ability.json` manifest, its read and action counts, and the platforms it supports.
Entorhinal checks the catalog metadata and files but does not parse `ability.json`.

The top-level `title` in `ck.json` is display text, required for themes and
optional for every other package kind.
It must be a UTF-8 string of 1–64 bytes with no leading or trailing whitespace.
The same characters as in defaults display text are refused: U+0000–U+001F,
U+007F–U+009F, U+2028, U+2029, and the bidirectional controls U+061C, U+200E,
U+200F, U+202A–U+202E, and U+2066–U+2069. Manifest verification and the publish
and release preview checks refuse an invalid title with `manifest_invalid`.
Themes use the structured rules below; other packages report the `title` field.
Titles are not unique and do not determine package identity or trust.
Apps use the package name when the title is absent and show the scope alongside
a title for packages outside `@cortexkit`.

Publishing or previewing an ability release requires `body.ability.namespace`:
1–32 bytes matching `[a-z][a-z0-9_]*`, excluding `constructor`, `prototype`,
and `then`. Namespaces need not be unique. The file named by
`body.capability.guide` must be non-empty UTF-8, at most 16,384 bytes, and must
contain the namespace exactly as written. Before planning an install, Entorhinal
checks the guide's encoding and size and validates the namespace if present;
Cerebellum checks that the guide also names the namespace and each operation.
Older versions without a namespace remain readable and installable; to publish
them again from this client, add a namespace and use a new version.

New plugin releases use [Agent Plugins 1.1.0](https://agent-plugins.org/specification).
List and hash `plugin.json` and all bundled files in `ck.json` as usual.
`plugin.json` names the package slug without `plugin-`; if it declares display
text, version or license, those values must match `ck.json`. A plugin can bundle
`skills/<folder>/SKILL.md` files and `assets/icon.png`. Each skill has UTF-8 YAML
front matter (at most 8,192 bytes between delimiters) with a string `name` equal
to the folder. Aliases, anchors, duplicate keys and custom YAML tags are refused.
Hooks are not supported.

A plugin can also ship `mcp.json` with one `streamable-http` HTTPS server. The
server must not have fixed `headers` or a URL with user information or a fragment.
`extensions["io.cortexkit"]` carries the sign-in method and any tool exceptions.
Any publisher may publish a plugin that connects to a service. With `mcp.json`,
`ck.json` requires a `title` of at most 40 bytes and `body.capability: {tag, guide}`.
The tag is derived from the package name; `guide` names one bundled `SKILL.md`
of at most 16,384 bytes. Without `mcp.json`, omit `body.capability`. The required
`body.skills` and `body.flows` lists name catalog or GitHub skills and catalog
flow dependencies, respectively, not bundled files. Publishing and release
preview refuse the old `body.connector` member. Previously signed releases
remain readable for updates.

Flow bodies are `{manifest, script | module}`, with exactly one executable file.
Entorhinal verifies either shape and stays engine-agnostic; the flow consumer's
check refuses engines it cannot run, before any consent card is shown.

```
ck packages registry add https://registry.example --scope @example --root root-1:<64-lowercase-hex>
ck packages registry add https://fallback.example --default --root root-1:<64-lowercase-hex>
ck packages registry repin https://registry.example --root root-2:<64-lowercase-hex>
ck packages registry list [--json]
ck packages registry remove https://registry.example
ck packages publish <package dir> --registry <url> --scope <name>
ck packages publish-release <release dir> --registry <url> --scope <name>
ck packages withdraw <name>@<version> --reason <text> [--registry <url>]
ck packages unwithdraw <name>@<version> [--reason <text>] [--registry <url>]
```

The CortexKit registry at `https://catalog.cortexkit.io` is built in: startup
adds it for **`@cortexkit` only**, never as a default. It uses the same allowlist,
redirect policy and verification as an operator-added registry, but its roots
come only from the build. The compiled set pins `root-1` to the Ed25519 public key
`1e5d2c254ad14a6c8a05849cf02a6fe31cfeb70910fb637ac4f9ecec62bcd087`
(vault key `signing:catalog-operator:1`, vault key ID `ea3adba201f71fff`).
An existing operator scope mapping is left untouched.

To opt out, run `ck packages registry remove https://catalog.cortexkit.io`.
Removal is remembered on this machine across restarts. As with any registry,
removal refuses with `registry_has_status` while accepted status or defaults
are held. Only a new build can replace the built-in root set; a repin or explicit
root flag for this endpoint refuses `registry_roots_compiled`. To restore the
built-in mapping after removal, explicitly add it again:

```
ck packages registry add https://catalog.cortexkit.io --scope @cortexkit
```

Migration 19 adds a machine-local scope opt-out table so removal and the opt-out
commit atomically. It is not journaled, rebuilt or shared; adopting a foreign store
as a different machine clears it along with registry mappings, keys and publisher
grants. Startup skips foreign stores. If the built-in row cannot be added, startup
still serves reads, logs a warning and retries at the next start. An existing
entry for the same URL under other scopes is preserved rather than silently
changing its authority.

A fresh machine receiving a move with `@cortexkit` packages uses the built-in
registry's online feed and key verification path, so it must reach
`catalog.cortexkit.io`; a network failure holds the move for retry rather than
using a starter bundle's stored proof of initial package status. The offline
starter-proof path is reached only after the operator removes the built-in
registry and no other registry maps that scope.

## Themes

Alfonso themes are catalog packages with `kind: "theme"` and a name such as
`@example/theme-grid`. In `ck.json`, set `title` and `license: "CC-BY-4.0"`, and
omit `body` and `requires` entirely. `title` and `summary` cannot contain `@`,
`://`, or `www.`, regardless of ASCII case. A theme has no separate logo; its
available modes and pictures come from its previews. `forked_from` and
`CHANGELOG.md` work as for other packages.

| Root member | Rules |
| --- | --- |
| `theme.json` | Required; ≤ 65,536 bytes; a JSON object with `schema: "alfonso.theme/v1"`. No duplicate member names in any object. In `light.ground` and `dark.ground`, a string `file` must name a background in the package, and a string `program` must name its pattern. Other members are unchecked. |
| `preview-light.png`, `preview-dark.png` | At least one; each is a PNG of exactly 1280 × 800 pixels and ≤ 614,400 bytes. |
| `background-light.png` / `.jpg` / `.svg`, `background-dark.png` / `.jpg` / `.svg` | At most one background per mode, each ≤ 4,194,304 bytes. A PNG or JPEG background is at most 8,192 pixels per side and 50,000,000 pixels in total. |
| `pattern.wasm` or `pattern.js` | At most one pattern; ≤ 1,048,576 bytes for Wasm or ≤ 262,144 bytes for JS. |

Besides these files, only `ck.json` and `CHANGELOG.md` are allowed. The archive's
own limits also apply. PNGs are checked through their image header (IHDR),
and JPEGs through the first frame header. The checker does not decode images.
Wasm must have the version 1
header, bounded section lengths, no duplicate non-custom sections and no imports.

SVG must be well-formed UTF-8 XML without a document type or processing
instructions other than the initial XML declaration. The root must be `svg`.
Only elements in the SVG namespace are allowed: `svg`, `g`, `defs`, `symbol`,
`use`, `title`, `desc`, `style`, `image`, `path`, `rect`, `circle`, `ellipse`,
`line`, `polyline`, `polygon`, `text`, `tspan`, `textPath`, `linearGradient`,
`radialGradient`, `stop`, `pattern`, `clipPath`, `mask`, `marker`, `filter` and
the SVG filter primitives. The checker uses local attribute names and decoded
values. It refuses `on*`, `base`, `srcset`, `ping`, `action`, `formaction`,
`poster`, and `data`. `href` and `src` must be a `#fragment`, or on an `image`
element, a base64 `data:image/png` or `data:image/jpeg` URL. In style elements
and any attribute value, `url()` is limited to those fragments and raster data
URLs; `image-set()`, `image()`, `src()` and backslashes are refused. At-rules are
refused in style elements and style attributes.

`catalog.preview_release` checks theme folders and `catalog.publish_release`
checks them again before asking for a signature. A theme cannot enter the
ordinary install target, defaults, or a starter bundle, and it cannot be pinned
to a Fonso or carried in a Fonso move.
A dependency on a theme is refused with `kind_mismatch`.

Theme rule failures use `manifest_invalid` with `detail.problems`, a list of
`{file, rule, limit}` objects sorted by file and then by rule, capped at 50 for
the first failing package. `detail.package` names that package when available.
The message describes the first problem. The rule codes are:

| Area | Codes |
| --- | --- |
| Manifest | `theme_manifest`, `theme_name_prefix`, `theme_body`, `theme_requires`, `theme_title`, `theme_title_address`, `theme_summary_address`, `theme_license` |
| Definition | `theme_json_required`, `theme_json_schema`, `theme_json_duplicate_key`, `theme_ground_file`, `theme_ground_program` |
| Members and size | `theme_preview_required`, `theme_background_count`, `theme_pattern_count`, `theme_unexpected_file`, `theme_bytes` |
| Raster headers | `theme_png_header`, `theme_jpeg_header`, `theme_preview_dimensions`, `theme_background_side`, `theme_background_pixels` |
| Wasm | `theme_wasm_header`, `theme_wasm_section`, `theme_wasm_duplicate_section`, `theme_wasm_imports` |
| SVG | `theme_svg_xml`, `theme_svg_doctype`, `theme_svg_processing_instruction`, `theme_svg_element`, `theme_svg_event_handler`, `theme_svg_attribute`, `theme_svg_address`, `theme_svg_style_url`, `theme_svg_css_at_rule`, `theme_svg_css_function`, `theme_svg_css_escape` |

See [the theme vectors](../test-vectors/catalog-theme-v1/README.md) for rule
limits and examples, including the refusal from the ordinary install target.

## Offline starter bundle

`ck packages seed <bundle file>` accepts only an operator-opened Direct route,
not another module or a flow, and needs no Verify it's you: it grants no authority.
Entorhinal verifies the entire strict `ck-starter-bundle/v1` ustar,
its root-certified signer, package records and archive bytes before publishing
archives and their embedded `ck.json` through the content-addressed `BlobStore`.
It creates no pins, grants, generations or journal entries. Repeating the same
bundle is idempotent. A bundle must be signed by a publishing key certified by
the compiled `CORTEXKIT_ROOT`. TEST-ONLY roots are injected only by tests.

The signed bundle document binds each exact record/status member through
`record_member_sha256`, checked before parsing. Bundle-attested initial statuses
use the same SQLite compare-and-update boundary as online statuses; a later feed
still needs a registry signer authorized by the pinned roots and refuses lower sequences or equal
sequences with different bytes as `feed_rollback`. The bundle pins no registry
key. Migration 11 is amended in place: starter statuses may precede registry
configuration, and a machine-local metadata proof re-authenticates them after
restart. Archives and manifests remain outside SQLite.

At startup, `<store folder>/catalog/starter-bundle.tar` is considered only when
the content store is empty. Loading runs on a background blocking worker, never
on startup or health. A private machine-local `catalog/starter-bundle.attempt.json`
records the attempt and its named outcome, including refusals, so a refused or
interrupted automatic load is not retried at every restart. An explicit seed
command is still allowed after an automatic refusal. The installer owns placing
the bundle file; seeding does not create a Fonso or activate its packages.

## Publishing

Pass the bare scope name to either publishing command, for example `--scope acme`.
The CLI also accepts the `@`-prefixed spelling and sends the canonical `@scope`
either way. Use the bare form in PowerShell, where an unquoted leading `@` is
splatting syntax. A scope name is 1–39 characters: lowercase ASCII letters and
digits, with single hyphens between them.

`catalog.publish` accepts the CLI-canonicalized absolute package directory, an
allowlisted HTTPS registry URL, and the package's canonical `@scope`. Only a
Direct operator route can invoke it; flow-scoped routes and other modules cannot.
Packing uses the pure crate's deterministic ustar writer: `ck.json` first, then
regular files ordered by path, with fixed metadata. Links and special files are
refused. Local caps, archive/manifest shape, scope, exhaustive file digests and
flow identity are checked before Verify it's you or any vault call. Checks
requiring registry state (scope grants, version reservations and quotas) remain
the registry's responsibility.

New package names must start with their kind prefix, such as `skill-` or
`memory-`. A successful versions read distinguishes a new name from a legacy
one such as `@cortexkit/mutation-proof`. If that read is unavailable, the module
leaves the check to the registry.

Verify it's you names the package, version, kind and complete archive SHA-256.
A summary over 200 characters is refused, never truncated. Approval gates signing,
not just upload. The published `cortexkit-claustrum-client` opens the vault route
as `reserved:entorhinal` with the supervised launch identity. It reads public key
metadata and signs the `ck-record/v1` domain-separated JSON Canonicalization
Scheme (JCS) input produced by `entorhinal-catalog`.
`@cortexkit` keeps using `signing:cortexkit-publish:1`. For any other scope, run
`ck account publisher-key --scope <name>` to provision `signing:catalog-publisher:<name>`
and grant Entorhinal read and sign access to that key. If the vault reports the
scope key missing on read or sign, publishing refuses with `publisher_key_missing`
before uploading anything. A missing key on read is reported before Verify it's
you. Entorhinal never requests or stores a private key.
The client owns bounded transient/transport retries; an audit `store_error` is
never accepted as a signature. Key-id mismatch or strict signature failure refuses
before storage or upload.

Signed records are fsynced and atomically persisted under
`catalog/publishes/<request digest>.json` in the local store folder **before** the
first upload. The internal request digest binds registry URL, scope and archive
SHA-256; it is not a new HTTP field or CLI flag. Every retry re-packs the directory
and checks the cached record/signature against its current bytes and vault public
key. Identical bytes reuse the signature after a lost upload reply, including a
module restart. Changed package bytes get a different request digest and require
fresh signing. If the publisher key in the vault was replaced after the record was
saved, and the record still verifies under the key that signed it, `catalog.publish`
signs the approved archive again and overwrites the record. A saved record that was
altered refuses `signature_invalid`. Publish calls are serialized within the module.

Upload uses the existing allowlisted registry client, sending `PUT` archive bytes,
`application/x-tar`, base64url-unpadded JCS in `CK-Record`, and lowercase hex in
`CK-Signature`. Only 307/308 redirects may preserve the upload, and they must remain
on the original origin and within the configured base path. Replies are bounded
and decoded as the contract's known publish fields, never passed through raw. A
malformed or mismatched success reply is `invalid_reply` with outcome unknown.
The reply carries the package version's first signed status (sequence 1, state
`available`). It must match the upload: the same name, version, archive digest and
publisher fingerprint. Its signature is authenticated with an online key named
by a pinned registry root.
`publish_unavailable` carries Retry-After advice; repeat the identical command to
resend the durable bytes (there is no internal upload retry or real sleep).
An existing version with different bytes is reported as `version_exists`.
Registry-identical publication is idempotent and returns its original reply.

### Publishing a release

`catalog.publishable_scopes {}` checks which publisher names can be used on the
computer receiving the call. It accepts the same routes as release preview and
publish. The query checks only publisher credentials listed by the local vault
with a `sign` grant; it reads their public keys but never signs or prompts. It
looks up each scope's mapped registry on that computer and checks the public key
against the registry's current keys over HTTPS. For `@cortexkit`, the key also
needs an unexpired certificate from the pinned CortexKit publisher root.

An `ok` result has two lists sorted by scope: `scopes: [{scope, registry}]` for
usable names and `other: [{scope, reason}]` for held keys with `not_mapped`,
`scope_unknown`, or `key_not_listed`. Scope names include `@`. Use the selected
`scope` and `registry` in `catalog.publish_release`. If the vault read fails or
any mapped registry cannot be checked, the result is `unavailable` with reason
`vault_unavailable` or `registry_unreachable` and no lists. Only an `ok` result
with no usable names should lead to a publisher setup message.

Put each package in its own immediate subfolder of the release directory (up to
32 packages). Files alongside those subfolders are refused. `ck packages
publish-release` previews the release using the same checks as single-package
publish and prints its packages and release digest. The digest covers the sorted
list of package names, versions, kinds and archive hashes. If that list changes
after preview, publication refuses before asking for approval.

Both release operations accept an unscoped Direct route or `reserved:callosum`
with a daemon-stamped federated `app` (paired Alfonso Desktop) or `phone` scope,
without a Fonso or flow claim. The release directory is always read on the
computer receiving the call, not on the asking device. Single-package
`catalog.publish` still requires a Direct operator route.

One Verify it's you on the asking device authorizes signing every archive in the
preview. Trusted local Alfonso Desktop also prompts. The summary includes the
scope, package count, full release digest and any asking-device label. It lists
as many package names and versions as fit and reports how many packages aren't
shown when there's room for that count. If the heading, full digest and device
label alone exceed 200 characters, publishing refuses with
`operator_summary_too_long`.

When a release outside `@cortexkit` has packages still to prepare, the module
reads the public key once before any prompt. If the vault reports the key
missing while signing a later package, the entire release refuses without
uploading any package. Otherwise, the module saves the signed records before
uploading, then reports an outcome for each package. A failed upload does not
undo successful ones. Rerunning the same CLI command with the same preview
(or retrying with the same API request key) reuses saved signatures and skips
uploads the module already recorded as successful, without Verify it's you again. If
signing was interrupted, signing any missing statements requires fresh presence.

### Withdrawing a version

`ck packages withdraw` stops new installs of a published version; computers
that already have it keep it. `ck packages unwithdraw` makes it available again.
Both sign a `ck-status-request/v1` statement with the same publisher key as
publishing, after Verify it's you. The statement names the version's archive
digest and the sequence of its current status, which the module reads from the
registry and authenticates first, so the registry refuses a request made
against an older status. The reason becomes part of the signed status. Nothing
is saved for a retry: repeating the command reads the current status again and
asks again. `--registry` is needed only when more than one registry is
configured.

### Registry mappings

A scope maps to exactly one registry. An explicit `@scope` mapping wins over the
single optional default; otherwise an unmapped scope is refused. Remapping means
remove, then add. Registry URLs must be HTTPS, without credentials, query, or
fragment; URL parser canonicalization and a trailing-slash normalization identify
an entry. Removal atomically clears its mappings, signer slots, feed and status
metadata, not its content-addressed blobs or publisher grant history.
Each time a registry is added, its entry receives a hidden random identifier,
called the entry's incarnation. The incarnation distinguishes the entry from an
earlier, removed entry even when URL, key and confirmation clock are identical.
In-flight requests carry the old identifier and cannot write to the
replacement. Repin preserves the identifier; registry list omits it.

Writes are Direct-only, refused on flow routes, and require Verify it's you
through the daemon before anything is written. Verify it's you texts
identify the URL and the SHA-256 of the canonical root set sorted by root id.
The write is refused if its Verify it's you text or a future remove text
would exceed 200 characters. For an operator-managed endpoint, repeat `--root`
to pin multiple roots and supply the entire desired set on repin. Any one pinned
root is enough. A root id is at most 64 lowercase ASCII letters, digits or
hyphens and starts with `root-`. A root id or public key cannot be reused for a
different signer.

Migration 11 reserves seven machine-local tables for registries, scope mappings,
registry keys, feeds, held status (including signer index), publisher grants (with
retained revocation time), and audit. These tables never join the identity
journal, shared state comparison, identity-change feed, or rebuild projections.
Migration 56 preserves historical signer slots and held statuses, drops the old
statements in which each status key vouched for its successor, clears v1 defaults,
and adds root state to the registry keys.
There is no SQLite blob column or blob index.

## Themes on this computer

Themes are signed `@scope/theme-…` packages, but they never enter a Fonso's
install set and give their publisher no permissions. The Direct-only
`theme.*` operations are listed in [the module surface](module-surface.md#themes).
The public listing and previews come from the registry mapped to `@cortexkit`.
Exact installs use the same registry, proving the publisher's keys for the
theme's own scope even when that scope is not mapped here. The service's look
controls listing, not the signed content. A named version can be installed
without being listed; a withdrawn, revoked or tombstoned version cannot.

After the record, signed status, manifest and archive verify, the reader
checks the same theme rules as the publisher. Only then does it put the files
in the private content store under `catalog/theme-blobs/<sha256>` and commit
the new inventory. A failed replacement leaves the old files readable.
Readers can pin a file hash when reading it in chunks. Cleanup keeps all
hashes still referenced by an installed theme, and frees the rest after a
replacement or removal and on startup. A restore onto another computer
clears the theme inventory and puts aside the old catalog directory with the
other machine-local files.

The hourly Catalog poll checks the exact signed status and the current look
of each installed theme. Subject to the normal status verification, a
withdrawal leaves local reads working. Revocation or a tombstone frees the
files and keeps a `removed` row so the app can explain what happened. An
unreachable service leaves the last known results alone. A listing that
falls back to a lower version never offers a downgrade. The `themes` change
marker advances when the inventory, a visible status, or an offered update
changes. An authenticated status hold survives removing or replacing a theme,
so serving an older signed status cannot undo a removal later. A replay of an
older available status still returns `package_removed`; different signed bytes
at the same sequence are treated as a broken package.

Publishing continues to use `catalog.publish_release`. `theme.published`
checks the same publisher scopes as `catalog.publishable_scopes`, then asks
for looks by names found in this computer's signed publish cache. The
service does not enumerate unpublished or refused names by scope, and themes
published from another computer are visible only there unless this computer
also has a local signed record for the name.

## Trust and durable status

`GET /v1/registry/keys` serves `ck-registry-keys/v2`, a list of independent
`ck-registry-key/v2` statements. A statement binds an online key to this endpoint
and is signed by its named root. It authenticates without any predecessor or
announcement interval. `valid_from` records when signing began; it is not checked
against status timestamps. The first root-signed statement names the existing
online signer with its original id, public key and `valid_from`, so existing
holds keep their signer. An unknown status signer on a package read triggers one
key-list fetch before verification is retried.

Only online keys may sign `available`, `withdrawn` and `revoked` statuses; only
pinned roots may sign `tombstoned` statuses. The wrong kind of signer refuses
`signer_not_allowed`. A root statement with `compromised_from` prevents that
online key from signing any status not already held (`key_revoked`), regardless
of timestamps. Replays of identical held records remain no-ops. Removing a root
preserves the ability to verify held statuses but removes authority to sign new
ones from that root and from online keys no longer named by any pinned root.
Registry removal refuses with `registry_has_status` while any accepted status is
held, even for an unpinned version: removal would discard history that protects
against rollback. Online-key rotation needs only a new root-signed statement.

Publisher keys from `/v1/scopes/{scope}` are used only for that scope at its
selected registry; another registry's same-named key id cannot supply trust. Historical rotations
check both signatures and lineage, ignoring a predecessor's retirement window
and ignoring revocations whose compromise time is later than the successor's
activation. Invalid rotations and their descendants are not trusted. Publisher
windows remain half-open and are checked against the status-attested publication
time. `CORTEXKIT_ROOT` certifies publishers and starter bundles, independently
of the registry operator roots. Test keys are never installed in production trust.

`verify_version` binds the scope and signed name/version to the request before
accepting status. Held archive digests, publisher fingerprints and publication
times cannot change. The authenticated package status is stored independently of
package manifests and archive blobs: an unavailable or tombstoned archive cannot
erase an authenticated status.
Restoration authenticates held bytes and their signer index and compares every
denormalized column; later repins and key compromises do not retroactively
invalidate saved statuses.
Package shape, signature and publisher trust pass before package-byte requests.
Tombstoned and blocking-revoked versions refuse before manifest or archive
requests, with `version_tombstoned` or `version_revoked` and the signed reason.
Withdrawn and non-blocking revoked versions remain fetchable so consumers can
read manifests for package versions already pinned to a Fonso. A withdrawn
version is no longer a new resolution candidate; a non-blocking revocation has a
compromise time later than the version's authenticated publication time.
Starter bundles initialize missing holds only; they never replace existing status
or advance its sequence. Registry updates from a starter hold still obey the
normal sequence and terminal-state rules.

Feeds use the same binding boundary for held and previously unheld versions,
without requesting packages. Polls refresh the registry key list. The cursor and
strong ETag advance only when every record applies or is an authenticated
duplicate. Partial acceptance keeps good records, but not the new cursor or ETag.
An incremental feed request falls back to the full feed when the registry's
incremental history has expired, or when an incremental record is refused as a
rollback (`feed_rollback`). An HTTP 304 Not Modified reply changes nothing.
The poll checks every key statement and stores the valid ones, including
compromise notices. If any statement was refused, the poll reports the first
refusal in health and skips that scope's status request: the list might be
missing an authenticated compromise notice. A refused statement alone does not
degrade active generations; only authenticated blocking status does so.
Status writes reapply against the current mapping, signer set and holds inside the SQLite
transaction. Verification rechecks again after downloads before publishing both
the verified manifest and archive within that fence.
An in-flight request cannot overwrite newer version status or attach old
signatures to a replacement registry's signer set.

Blob publication is not a cross-resource transaction: status is already durable,
and verified bytes are atomically renamed while the final status check is fenced.
A storage failure keeps accepted status. A crash after rename may leave a verified
orphan blob; every read still hashes the whole blob. An interrupted temporary file
is not addressable as a blob, and no partial or unverified bytes become servable.

## Publisher grants

Publisher trust is Direct-only, forbidden on flow routes, and asks for operator
confirmation naming **install**, the publisher fingerprint and the placement
Fonso. It authorizes install only, not future upgrades. The ceiling is the sorted
union of authenticated manifests in that Fonso's pins. A held archive supplies
`ck.json`; otherwise the selected registry supplies the bounded manifest bytes.
Their SHA-256 and strict manifest name/version must match the pin. Any failure
returns `manifest_unavailable` with the package identity, without writing a grant.
Production uses the Fonso's stored authenticated pins (`StoredPins`), filtered
by publisher fingerprint. An absent authenticated pin set refuses rather than
minting an empty capability ceiling. The Verify it's you summary includes the complete
granted capability ceiling (or `none`) when the identity and tokens fit within
200 characters. Otherwise it retains the full publisher and placement identity:
an unbounded token list cannot fit without truncating the authorization facts.

A grant's ceiling is the list of capability tokens it allows. An empty ceiling
covers packages that need no capability tokens. Coverage otherwise requires an
unrevoked grant row for the package's publisher fingerprint, the operation and the
placement Fonso, capabilities within its ceiling, and no scripts.
Root-certified CortexKit packages never need publisher grants; their pins cannot
be used to mint one. A different recovered publisher key inherits no grants.
Refresh preserves the row id, unions ceilings, replaces time/card reference and
clears revocation. Revocation retains history. Insert, refresh and revoke append
`grant_insert`, `grant_refresh` and `grant_revoke` audit rows atomically, including
the acting principal. `permissions/v1` lists them under `catalog_publisher` and
revokes them; disposed Fonsos and revoked rows are hidden. These rows never travel
through the shared log. `agent.audit_list` does not expose catalog audit rows.

## Transport and blobs

The registry client uses reqwest with default features disabled and rustls's
bundled WebPKI roots. It never uses a native TLS provider or system proxy.
Production construction accepts HTTPS only; loopback HTTP construction exists
only in tests. Every request, including every redirect, is checked against the
configured registry origins and base-path boundaries. Ten redirects are allowed.
Scope selection is explicit mapping first, then default. Client limits are
constructor inputs; module defaults are 10 seconds to connect (including TLS),
120 seconds total for archives, 30 seconds for JSON and manifests, 10,485,760
archive bytes, 65,536 manifest bytes, and 8,388,608 JSON bytes. The streamed byte
limit applies even without Content-Length. The total deadline spans all redirects
and body chunks. Archive reading and digest checks use `entorhinal-catalog`, not
another tar implementation.

`publish_unavailable`, `status_key_unavailable`, and `status_unavailable` HTTP 503 refusals are typed
`NetworkError::Retryable` values, carrying the registry refusal kind and parsed
`Retry-After` advice. The parsed `Retry-After` delay, whether given as
delta-seconds or an HTTP date, is capped at one hour;
a missing header uses the named `DefaultMissing` policy and an invalid header
uses `DefaultInvalid`, both defaulting to 60 seconds. Past HTTP dates give zero
delay. Error response bodies use the JSON reply cap. The client never retries
these refusals internally: the caller chooses whether and when to repeat the
same request unchanged. For withdraw and unwithdraw, `status_unavailable` means
nothing committed, so the identical `after_sequence` compare-and-set can be
retried. A lost race remains the non-retryable HTTP 409 `status_sequence_conflict`,
even when a `Retry-After` header is present. A 410 with `feed_after_unavailable` is separately typed
as `NetworkError::FeedAfterUnavailable`, so a feed caller can request the full
feed when the registry's 30-day incremental history has expired. This transport
does not ingest feeds or perform that fallback internally.

Blobs are `catalog/blobs/<sha256>` beside `store.db`, in private `0700`
directories. Publication uses a private exclusive temporary file, file fsync,
rename, and directory fsync on Unix. Existing blobs are reused only after a
successful digest check. Failed pre-rename publication cleans up its temporary
file. Temporary filenames cannot be requested as blobs. Every read hashes the
whole bounded file and serves a slice from exactly those verified bytes; no
package data is written to SQLite or to the identity journal.

`catalog.read_blob {sha256, offset, length}` is asynchronous and requires a
`reserved:<module>` caller whose current daemon catalog entry declares the exact
one of `ck-catalog-consumer-skill/v1`, `ck-catalog-consumer-persona/v1`,
`ck-catalog-consumer-flow/v1`, or `ck-catalog-consumer-memory-profile/v1` in
`provides`. There is no generic consumer capability. It rechecks the daemon catalog
on every call rather than caching a possibly stale admission. `length` must be
1..=1,048,576, the range cannot overflow, and offset must not exceed the total
length. The response is `{bytes: <standard-base64>, offset, total}`. Reads clip at
EOF and are empty only there. Refusals include `catalog_consumer_required`,
`blob_request_invalid`, `blob_unknown`, `blob_corrupt`, and storage errors.

## Verification boundary

Loopback tests serve unchanged signed test documents and archives on
contract HTTP paths, plus programmable redirects and barriers. No new private
signing keys are introduced. Clock-sensitive tests advance Tokio's paused clock;
loopback socket tests keep that clock fixed while OS I/O completes. The pure
crate's archive failure corpus is also fetched through the transport.

Whether macOS shows its network permission prompt for a new user account remains
a manual deployment check; Linux CI cannot observe it. The dependency inventory
below records the additional lockfile packages introduced by the transport and
base64 encoding.

## Dependency inventory

Trust tests add `ed25519-dalek 2.2.0` as a module dev-dependency only, at the
already locked version. No package versions or runtime dependencies are added.
Extra signed HTTP replies use only published TEST-ONLY signing keys (test keys
whose private seeds are public) from
`crates/entorhinal-catalog/tests/vectors/ck-catalog-v1/statements.json`; those
keys gain no trust merely because tests generated a signature.

New direct module dependencies: `entorhinal-catalog` (workspace path),
`reqwest 0.12.28` (default features off, `rustls-tls`), `base64 0.22.1`,
and already-locked `chrono 0.4.45` (default features off, `std` only).
Existing locked package versions were preserved. Packages newly resolved in the
lockfile for these transport dependencies, including optional and non-Linux
target dependencies:

- `atomic-waker 1.1.2`
- `base64 0.22.1`
- `base64 0.23.1`
- `bumpalo 3.20.3`
- `cfg_aliases 0.2.2`
- `chacha20 0.10.2`
- `form_urlencoded 1.2.2`
- `futures-channel 0.3.34`
- `getrandom 0.4.3`
- `http 1.5.0`
- `http-body 1.1.0`
- `http-body-util 0.1.5`
- `httparse 1.10.1`
- `hyper 1.12.0`
- `hyper-rustls 0.27.10`
- `hyper-util 0.1.21`
- `icu_collections 2.3.0`
- `icu_locale_core 2.3.0`
- `icu_normalizer 2.3.0`
- `icu_normalizer_data 2.3.0`
- `icu_properties 2.3.0`
- `icu_properties_data 2.3.0`
- `icu_provider 2.3.1`
- `idna 1.1.0`
- `idna_adapter 1.2.2`
- `ipnet 2.12.2`
- `js-sys 0.3.106`
- `litemap 0.8.3`
- `lru-slab 0.1.3`
- `percent-encoding 2.3.2`
- `potential_utf 0.1.6`
- `quinn 0.11.12`
- `quinn-proto 0.11.19`
- `quinn-udp 0.5.16`
- `r-efi 6.0.0`
- `rand 0.10.3`
- `rand_core 0.10.1`
- `rand_pcg 0.10.2`
- `reqwest 0.12.28`
- `ring 0.17.14`
- `rustc-hash 2.1.3`
- `rustls 0.23.46`
- `rustls-pki-types 1.15.1`
- `rustls-webpki 0.103.15`
- `rustversion 1.0.23`
- `ryu 1.0.23`
- `serde_urlencoded 0.7.1`
- `sync_wrapper 1.0.2`
- `thiserror 2.0.21`
- `thiserror-impl 2.0.21`
- `tinystr 0.8.4`
- `tinyvec 1.13.3`
- `tokio-rustls 0.26.6`
- `tower 0.5.3`
- `tower-http 0.6.11`
- `tower-layer 0.3.3`
- `tower-service 0.3.3`
- `try-lock 0.2.5`
- `untrusted 0.9.0`
- `url 2.5.8`
- `want 0.3.2`
- `wasm-bindgen 0.2.129`
- `wasm-bindgen-futures 0.4.79`
- `wasm-bindgen-macro 0.2.129`
- `wasm-bindgen-macro-support 0.2.129`
- `wasm-bindgen-shared 0.2.129`
- `web-sys 0.3.106`
- `web-time 1.1.0`
- `webpki-roots 1.0.9`
- `windows-sys 0.52.0`
- `windows-targets 0.52.6`
- `windows_aarch64_gnullvm 0.52.6`
- `windows_aarch64_msvc 0.52.6`
- `windows_i686_gnu 0.52.6`
- `windows_i686_gnullvm 0.52.6`
- `windows_i686_msvc 0.52.6`
- `windows_x86_64_gnu 0.52.6`
- `windows_x86_64_gnullvm 0.52.6`
- `windows_x86_64_msvc 0.52.6`
- `writeable 0.6.4`
- `yoke 0.8.3`
- `yoke-derive 0.8.4`
- `zerotrie 0.2.5`
- `zerovec 0.11.8`
- `zerovec-derive 0.11.6`

## Fonso pin sets and local execution state

Migration 12 adds `catalog_pin_set` (one stored `pin_digest` per Fonso) and
`catalog_pin` (one row per agent/name). Pins contain name, version, kind, manifest
and archive SHA-256, publisher fingerprint, `root` and `range`. `root` marks a
package named directly in an install or upgrade request rather than reached only
as a dependency. Its `range` records the requested semver range; transitive pins use
`root=false` and `range=null`. Pins contain no machine-local generation id or
publisher trust fact. An empty set has the digest of the empty JCS array.

The digest is **lowercase SHA-256 of a JCS array sorted by name**. Each object has
exactly `{name, version, manifest_sha256, archive_sha256,
publisher_fingerprint, root, range}`; `root` is a boolean and `range` is a string
or null. Fonso id and kind are excluded. A fixed two-pin test fixture checks this
encoding and proves that changing root metadata changes the digest. One core validator and
one digest function serve local writes, remote apply, snapshots, verify and rebuild.

`catalog.pin` replaces one complete set, with shared entry shape
`{op: "catalog.pin", agent_id, pins, pin_digest}`. With the identity log enabled,
the module records a pending log append before committing its journal and pin
projection together, so an uncertain network reply can be retried with the same
bytes. This internal write helper adds no public pin RPC. Remote changes require an existing live Fonso,
unique canonical names, valid versions/ranges and lowercase 64-hex digests.
Snapshots may retain pins of terminal Fonsos for identity history. Generic
`project.shared` changes cannot write pin tables. Pins participate in shared
snapshots and journal replay, but never in `IDENTITY_CHANGE_OPS` or `agent.changes`.

A `memory-profile` manifest declares `role: project`, `agent` or `base`. Only a
project profile may declare `default_for`, a non-empty list of unique canonical
names. A Fonso profile can be a Fonso root or the `memory_profile` dependency
of a persona; either way it occupies the Fonso's one memory-profile slot. A
project profile cannot be a Fonso root or a persona's Fonso part, and a base
profile can only be a dependency. A memory-profile pin records its verified role
when known, without including it in `pin_digest`.

`project.pack_change_preview {project_id, domain?}` asks Magic Context which
default memory pack would take over without an explicit pack, and how many
memories nightly upkeep would skip. Omit `domain` to preview the current kind.
Before calling `project.set_domain`, pass a proposed canonical `@scope/name`
or `domain: null` for no kind. The preview does not change the project.
Do not pass `name` or `version` in the same request as `domain`; that returns
`invalid_params`.

A fallback preview has `target_pack: null` and retains `current_pack`. If an
explicit pack is set, it still takes precedence after a kind change. The reply
can include `default` with `affected`, `affected` alone, or `count_unavailable`
when Magic Context cannot supply a count.

`catalog_plan`, `catalog_generation` and `catalog_transition` are machine-local,
not journal projections. `catalog_generation.publisher_facts` records the package
scope and the install-time first-party certificate result beside each generation;
this is deliberately not copied with shared pins. Plan creation is self-targeted,
live-agent-only, and accepts install/upgrade for the calling Fonso, not `hire` (creating another Fonso)
or workspace/project-wide placement targets. Agent-tool and app plans can become ready for skill, flow and persona packages. Plugins and
standalone roles belong on the computer install target. Plans start pending and
become ready or failed. Approval of a ready plan creates one approved generation;
installed is reserved for consumer bookkeeping.
Readiness, activation and degradation are separate store transactions. Approval
checks the base pin digest and held closure status snapshot (`plan_stale`); changes
outside the closure do not stale it. Revoked/tombstoned closure members block
activation. The Fonso approval coordinator uses the shared pin writer in the same
transaction as the local generation, consent receipt and optional publisher grant.
When sharing is enabled, all these writes wait for the identity-log append to be
confirmed; a refusal rolls them all back. Authorization evidence stays in the
local journal and audit; the replicated pin entry carries only the pin set.

Every applied plan or generation transition (plan create, ready and failed;
generation approve, ready, active and degraded) records its original result and
argument digest locally.
Repeats return that result, even after a later transition; reuse with different
arguments is `request_key_conflict`. A partial unique index permits at most one
active generation per Fonso. Activation supersedes the previous active (including
a degraded former active) and activates the ready replacement in one transaction.
The old row and closure remain available while consumers finish switching away
from the old packages. **Superseded is local bookkeeping,
never a catalog wire state**; generation reads expose only the contract's
installed/approved/ready/active/degraded states.

## Computer-wide roles, plugins, and abilities

`ck packages install --computer @scope/plugin-name[@version]` and
`ck packages remove --computer @scope/plugin-name` change the computer install
target. To change the version of an already-installed package, use
`ck packages update --computer @scope/plugin-name@1.2.3 [--json]` with an exact
version. To update several installed packages together, pass more than one
`name@version` after `--computer`, up to 16 distinct names. The same commands work for roles
and abilities. Install and update both use
[install review v2](#install-review-v2) (`catalog.review_prepare` with
`review: "v2"` and `catalog.review_apply`) to prepare and apply the change.
Entorhinal verifies the proposal before asking
for Verify it's you, releases the store and writer lock while waiting, and
checks the selection and trust facts again before committing. A new approval
is required if those facts change. Verify it's you approves the exact closure once;
it does not confer a standing publisher grant. There is no Fonso write or
trusted-desktop bypass.

The terminal shows any install or update review on stderr (as JSON with `--json`)
before Verify it's you on the computer. An update review lists what changes or
stays installed, including dependencies, and how many uses the update affects.
Flow facts print as compact summaries (access, update rows, warnings, and script
SHA-256) rather than inline script text. Add `--show-source` to
`install --computer` (or `update` / `remove --computer`) to also read and print
the full flow script from `catalog.review_source`, verified against that
SHA-256, before confirming. A single-package review with choices must be approved in the Alfonso app. The
terminal cannot approve a batch with choices, and batches are not available in
the app. If the review changes, the command shows the replacement and exits
without approving it; rerun the command to continue. The apply result goes to stdout.

A single update requests one exact version of an installed package, whether it is a
selected root or a dependency. A name outside the install set refuses
`not_a_root`. Updating a dependency does not make it a selected root. The
requested version must satisfy every installed package that depends on it;
otherwise `pin_conflict` names the excluding range and dependent (`requested_by`).
For example, a persona with a `^1.0.0` requirement can keep its own version
while its flow moves from `1.0.0` to `1.0.1`, but will not accept `2.0.0`.

On a single update, the other selected roots keep their exact versions, and so do
dependencies that those roots also use, while their held versions still fit. A
dependency that only the updated package uses is not held: it moves to the highest
available version that the new release accepts, even if its held version would still
fit. A dependency shared with another selected root moves only when the new release
needs a different version of it. It then takes the highest available version that every
package depending on it in the new closure accepts. Every version chosen this way
follows the same trust and status rules as any install. A dependency that nothing in
the new closure needs is removed. If no version fits every dependent, the update
refuses `pin_conflict` with the dependency, its held version, and the range and
dependent that the held version does not satisfy. Adding a package (including
hiring or importing a persona) keeps every installed dependency at its held version
while that still fits and otherwise follows the same rule, except that an add refuses
with the original `pin_conflict` rather than downgrading a held dependency.
Neither an add nor a single update changes another selected root. If interlocked
roots cannot move one at a time, their single updates refuse with
`pin_conflict` or `no_matching_version` and identify the incompatible ranges.
Every dependency that moves appears in the review's `packages` as `updated`
with its `from_version` and in consumer checks, with `replaces` for consumers
that ask for it. Explicit update reviews also include the move in `update.rows`. See the
[flow patch review](../test-vectors/catalog-review-v2/dependency-flow-update.json).

A batch resolves every named package at its requested exact version in one
resolution. Like a single update, it accepts selected roots and dependencies,
in any mix: updating a dependency does not make it a selected root, and a name
outside the install set refuses `not_a_root`. Installed packages that the batch
does not name must accept every requested dependency version; packages named in
the batch are checked by the ranges of their new versions. Other roots stay
exact and the shared-dependency rule still applies. A remaining pin conflict
refuses with the same `pin_conflict` detail. The batch has one review, one
computer confirmation and one install-generation change. See the
[served batch update](../test-vectors/catalog-review-v2/multi-update-direct.json).

Abilities can only be installed on the computer target, not for a Fonso.
If the ability does not list this computer's platform (`macos`, `linux`, or
`windows`), install planning refuses with `platform_unsupported`,
`detail.field: "body.ability.platforms"`, and `detail.platform` set to the
computer's platform. This happens before the install review; see the
[served refusal](../test-vectors/catalog-install-target-v1/platform-unsupported.json).
Cerebellum consumes abilities through `ck-catalog-consumer-ability/v1`. An
installed ability is off for each Fonso until enabled in Cerebellum.

If the checks for newly added packages return card facts, picks, or connection needs, the
first request returns the [computer install review shape](#installing-from-the-alfonso-app)
without changing pins or prompting. The first requested addition is the review
subject. Packages already in the locked closure do not supply review sections or
picks, and remove-only edits use the ordinary summary prompt. To proceed, submit
the same edit and `request_key` with `approve: {review_digest, selections?}`.
Entorhinal checks the review again before showing the usual computer confirmation.
`review_changed` supplies the updated review in `detail`; `review_expired` needs a
new request key. Invalid selections are refused before the prompt. After
confirmation, the operation returns the ordinary `{generation, noop, pin_digest}`
result. See the [served examples](../test-vectors/catalog-install-target-v1/reviews.json).

The shared journal stores the exact roots, their install provenance, and the
exact dependency lock. Each computer fetches and verifies locked catalog
packages against its registry, including packages it will not apply. This keeps
the verified dependency graph intact. A receiving computer does not inherit
approval of a third-party publisher: preparation of an applicable package waits
with `publisher_trust_required` until the person approves it on that computer. To approve the
same selection without changing it, submit an install with the root's exact
version on the receiving computer and approve at Verify it's you.

If the daemon catalog has no installed, enabled module declaring a package's
consumer kind, the package is skipped locally (`no_consumer`). This does not
apply to skills: a skill that is still needed requires its consumer. Dependencies
no longer reached from any applicable root are also skipped (`dependent_skipped`),
including skills. A skill needed by another applicable root still prepares
normally. Skipped packages need no consumer check, prefetch, acknowledgement,
or local publisher approval, and are omitted from all consumer closures.
When preparing a locked generation, Entorhinal also skips local capability and
platform eligibility checks for those packages. Exact identities, dependencies,
statuses and signatures are still verified. Install planning rules are unchanged.

A consumer's generation check can leave out a package that needs a module
turned off in the daemon's settings on this computer (`module_off`, with
`module` naming it; see `skipped` under `catalog_consumer.check` below).
Entorhinal leaves that package out of the generation, along with dependencies
reached only through it (`dependent_skipped`). Everything else still installs.
`catalog.install_status` lists the skip as
`{name, version, reason: "module_off", module}`, and `catalog.installed`
reports the package with `here: "skipped"`, as for `no_consumer`. Nothing beyond
the generation is stored. While the generation stands, it is kept until the
daemon catalog no longer shows that module as turned off: the module is
listed, and its settings don't turn it off. The next pass then prepares a new
generation and checks the package again. Install reviews treat a package that
the newest generation for the current selection skipped this way like a
`no_consumer` skip: it is not checked and the review is incomplete. Review
checks never ask consumers to skip a package, so a review of a package that
no generation has skipped yet still sends it to the consumer check.

A package whose locked release needs capability tokens
(`requires.capabilities`, `cap/<area>[.<verb>]@<major>`) that no module here
provides or declares waits on this computer. If the package is already active,
the computer keeps that exact release so the consumer does not remove its
state. Otherwise it leaves the package out, along with dependencies reached
only through it. Other installs, updates, and removals still apply. The shared
lock continues to name the same release for all computers. If no module here
consumes the package, `no_consumer` still takes precedence.

A held release can use a named dependency that still fits. Otherwise the
computer keeps its active dependency, even if the dependency was removed from
the lock. A named release incompatible with a held dependency is in turn held
if already active, or skipped if not. This continues until no more packages
need to be held. A removed package is not held unless a held release still
needs it. A withdrawn release may be held; a revoked or missing held release
or an unsatisfied held dependency still refuses the build.

`catalog.install_status` lists the named release as
`{name, version, reason: "capability_missing", tokens}`. For a dependent hold
or skip, `tokens` comes from the package that started it. `catalog.installed`
shows the held release as `here: "active"` and the named release as
`here: "skipped"`. If both are the same release, for example after a module
downgrade, it is only active, not skipped. Consumers check, prefetch and
receive the actual closure, including held releases, without skip details.

A running module provides a token by declaring `cap-<area>-<verb>/v<major>`.
Once an enabled module declares one of the missing tokens, the next pass
rechecks the selection; if the module is still starting or updating, the
build waits for the token instead of applying the named release prematurely.
Until something changes, no new generation is prepared. Local edits keep the
named release without needing its tokens unless the edit asks for a new
release. Reviews treat the skip like `no_consumer`, as for `module_off`.
An older build can read the stored generation, including held releases, but
refuses the next build that needs a hold.

A module absent from `catalog.list` does not count as installed for this
purpose. A `disabled` row normally permits a skip, but the daemon also reports
a runtime stop as `disabled`. If the module had packages in the active install
generation and was required to acknowledge it, reconciliation holds with
`consumer_unavailable` rather than dropping those packages. A declaring module
in `starting`, `restarting`, `stopped`, `failed`, or an unknown state still
counts as installed, so a package that needs it holds with `consumer_unavailable`.
When a non-running, enabled module's entry omits its capability declarations,
Entorhinal cannot tell which kinds it consumes and holds generation preparation
with `consumer_unavailable` instead of skipping packages. A `running` module
must also be ready and routable.
Entorhinal rechecks applicability when the daemon catalog changes, including when
a module is installed, uninstalled, enabled or disabled. This relies on the
installed-module catalog in subc-daemon 0.62 and later to keep configured modules
listed during a swap. On older daemons without that catalog, a swap can still
look like absence.

The package status on this computer shows what's ready to use, what still
needs to take effect, and any packages that were left out. A failed preparation
names the module and package if known. The command-line view
(`ck packages status --computer`) uses the module's display name; `--json`
returns the complete `catalog.install_status {}` reply.
See the served examples for [skipped packages](../test-vectors/catalog-install-target-v1/skipped-generation-status.json)
and [a stalled update](../test-vectors/catalog-installed-v1/pending-error.json).
Both `catalog.install_status` and `catalog.installed` report `pending_error`
with a `code`, optional `module_id`, and optional `package` (`name@version`).
When a module refuses a group of packages without identifying a specific one,
the package is omitted. After a restart a recurring build failure is logged on
the first failed attempt even if its code has not changed.
The shared selection and both move-readiness digests include skipped packages.
Trust-waiting diagnostics exclude skips once there is a matching ready or active
generation. Before such a generation exists, the diagnostics conservatively
include all unapproved pins; this clears as the computer prepares the generation.

When a hub is selected, all verified live computers must advertise
`catalog.install_target_set` in their signed `node.<box>` record's `shared_ops`
list. A missing advertisement or capability refuses the write with
`peer_build_too_old` and the affected computer names (box IDs when unnamed).
If an advertisement cannot be read or verified, retry the write after
`hub_unavailable`; this does not establish that a computer needs an upgrade.
Every member must also advertise `catalog.install.connect_ref` before an
approved install or a snapshot can share a `connect_ref`. A member missing the
capability makes Approve refuse with `peer_build_too_old`; the install does not
proceed without the reference.
With sharing off, the write is local and is not gated. A first hub bootstrap
has just one member, the computer enabling sharing. Its `shared.snapshot`
includes an existing local install selection and omits the install tables if
the selection is empty. Once the gated operation or a snapshot with the new
tables is in the log, a computer must run a build that applies it before
joining, rejoining or pairing. An older build that returns stops syncing at the
first unsupported entry until upgraded. Deploy the computer-record reader to
every computer before deploying the build that advertises the capability.

Consumers subscribe to `catalog.install` in `entorhinal.changes` and re-read
`catalog.install_generation {}` when the marker changes. The active and ready
closures are filtered to the caller's declared catalog consumer kinds. A
dependency includes `dependency_of` so its consumer can decide how to make it
available; Entorhinal does not add it to anyone's Fonso pins. Plexus uses the
plugin pin as proof and reads its checked bytes through `catalog.read_blob`.
An approved computer review adds its `review_id` as the local generation's
`card_id` in generation reads and acknowledgement replies. The prefetch request
includes the optional `card_id` only for a consumer whose own check supplied
facts or picks for the review. The consumer uses that ID with
`catalog.card_status` to read its saved selections.
Neither the review nor its selections are shared: another computer reconciling
the same target receives no `card_id` for that review.
Each required module acknowledges with `catalog.ack_activation {target:
"install", generation}`; the last acknowledgement makes the generation active.
A removal is a replacement generation: consumers remove their old work and
acknowledge even if the new filtered closure is empty. The generation and its
consumer acknowledgements are local to the computer and are not agent-move data.
Uninstalled or disabled consumers are not required to acknowledge replacements.

### GitHub skills in the install set

Add a skill with `catalog.install_target_set` and an `add` entry
`{name: "github:owner/repo#skill", commit, content_sha256}`. The commit is a full
40-digit lowercase hexadecimal Git object ID; `content_sha256` is the 64-digit
lowercase SHA-256 of the canonical skill-folder listing, which records each
regular file's Git mode, SHA-256, and relative path in path order. Pass neither
field for a catalog package. To move an installed skill to another commit, use
`update: {name, commit, content_sha256}`. The edit never promotes a dependency
to a root. A selected persona or plugin supplies the starting commit and hash
for a new leaf; once held, the install set's pin wins. A leaf disappears when
its last declaring package leaves unless the person also installed it as a root.

A GitHub add or update returns a review. Entorhinal shows the repository,
folder, abbreviated commit and hash (and both commits for an update), and
Prefrontal supplies the skill text. Approving the review grants no publisher
trust. `catalog.update_preview` refuses `diff_unavailable`; only the consumer
has the files. A Fonso's install proposal uses `catalog_install {package,
commit, content_sha256}` and always requires approval for a new skill.

GitHub pins carry `source: "github"`, `repository`, `skill`, `version` (the
commit) and `content_sha256`. `catalog.installed` and the skill consumer get the
source fields without a publisher. There are no manifest or archive digests,
blobs in Entorhinal, or registry status records for these skills. Existing
catalog entries have no `source` field and keep their original shape.

On each computer the skill consumer fetches and verifies the folder. Its
`catalog_consumer.prefetch` reply includes `github_skills: [{name,
content_sha256}]` in `result`, reporting the hashes it computed for the
requested GitHub entries. A duplicate or unrequested name makes the reply
malformed. No report means the generation is still preparing. A different
hash blocks readiness with `pending_error: {code: "source_hash_mismatch"}`;
the prior active generation remains unchanged. Consumers that don't declare
the skill kind receive no GitHub entries.

Before writing an entry that carries a GitHub pin to a hub, every member must
advertise `catalog.install.github` in `shared_ops`, or the write refuses
`peer_build_too_old`. A GitHub root is still a skill root and also requires
the fleet's `catalog.cutover` capability. Install readers that accept the
[served examples](../test-vectors/catalog-github-skills-v1/) before using the
feature on a shared fleet.

## Installing from the Alfonso app

`catalog.app_install` and `catalog.trust_publisher` are retired. Both refuse
with `operation_retired`: `catalog.app_install` names
`catalog.install_target_set` as its replacement, and `catalog.trust_publisher`
has no replacement. The current install flow does not use or create publisher
grants.

The app installs with `catalog.install_target_set`. Send `request_key` and an
`add` entry with `name` and an optional exact `version`. Omit `version` to let
the resolver pick a version. Dependencies resolve automatically. The call is
admitted from an operator-opened `Direct` route or from a paired phone. A
paired phone asks for Verify it's you on the phone.

Both can use `catalog.update_preview` to preview an update before installing it.
The [paired-phone install sample](../test-vectors/catalog-install-review-v1/phone-third-party-review.json)
and [paired-phone update sample](../test-vectors/catalog-update-v1/phone/)
show how a phone reviews and approves a third-party package.

Packages with no consumer facts, picks, or connection needs install in one call
after the computer's confirmation.

When a consumer supplies `card_facts`, picks, or connection needs, the call returns
`{state: "review", review_id, review_digest, subject: {name, version, kind, title?}, publisher,
sections, picks?, needs?, presence}`. No pins change and no approval is recorded.
The optional `subject.title` comes from the verified manifest. Show it alongside
the subject's package name, not instead of it. Nested packages and flow rows
do not gain a manifest title.
`sections` has one `{label, value, flow?}` row per consumer sorted by module ID.
Each value is the consumer's full, exact `card_section` text. If the review
subject is a flow and the consumer checked only that exact name and version,
the row includes the structured `flow` supplied for it, if any. Otherwise `flow`
is absent. The app can render the structured view in place of `value`; it renders
consumer content and optional `picks` as supplied and adds no wording. Consumers'
proof facts are not shown in the review. `publisher.first_party` is `true` only
if the subject's signing key is certified by the pinned CortexKit root, the
same evidence that exempts a package from publisher grants. Otherwise it is
absent, never `false`; the package name isn't evidence. The SHA-256
`review_digest` binds the canonical review, including any `flow` and `first_party`
fields, and the exact package closure. Retrying the call with the same key
returns the saved review. Structured flow data does not by itself trigger a
review. See the [compact flow samples](../test-vectors/catalog-install-review-v1/).

When the subject is a persona, `subject.summary` comes from its verified
manifest. `packages` lists the edited roots and their resolved dependencies,
including the subject, sorted by name. Each catalog package has `name`,
`version`, `kind`, `summary` and `status`; personas with a parent also have
`extends`, the parent's package name. `status` is `present` if that exact
version is already in the fleet install set and `added` otherwise. GitHub
skill rows have `commit` and `content_sha256` instead of `version` and
`summary`, since they have no signed catalog manifest.

A persona review can include `flows` on the flow consumer's section. Each
row is `{name, version, status, defined_by, flow}`, sorted by flow package
name. `defined_by` holds `{persona, need}` rows, sorted by persona name,
for every persona in the closure that lists the flow. `need` is `mandatory`,
`recommended` or `optional`. An unlisted flow dependency has `defined_by: []`.
The list is all or nothing: the section's consumer must have checked every
flow in the closure and returned a complete entry for each one. Otherwise
`flows` is absent and the app uses the full `value` text. A consumer that only
checked present flows may have no text; its section has `value: ""` and is
omitted entirely if no complete list is available. The persona fields bind
`review_digest`, including the installed status. The single `flow` field
for a flow subject is unchanged.

`needs` contains `{provider, resource?, consumer, connect_ref}` rows for the
app's Connect buttons. A resource identifies the server to sign in to and is
passed through unchanged. Each consumer has one row per distinct provider and
resource pair, sorted by provider, then consumer module ID, then resource
(absent first). When there are no rows, `needs` is omitted. The same 32-character
lowercase hexadecimal `connect_ref` goes to each consumer and is reused for
approval rechecks and replacement reviews under the same request key. Use a new
request key to start with a new reference. `review_digest` binds the provider,
resource, and consumer for rows that specify a resource, but not provider-only
rows or `connect_ref`. A changed resource requires a new review; approval does
not require connecting first. Hire reviews use the same shape and rules.

To approve, send the same edit and `request_key` with
`approve: {review_digest, selections?}`. If there are picks, `selections` maps
each section key to an array of distinct offered IDs under the same rules as
install-card picks. Missing or invalid selections refuse with `pick_invalid`.
Entorhinal resolves and checks the edit again. Each resolution refreshes status
and publisher trust per scope. Exact pins can reuse verified records from a
process-local cache, with their publisher trust checked again and both blobs
hashed on read. Unpinned versions still use a fresh listing. Another refresh
after the person confirms their presence catches changes while they waited.
If the review changed, `review_changed`
returns a new review in `detail`. Redraw it and ask the person to approve the new
digest. A review expires ten minutes after the first offer, even if replaced;
on `review_expired`, start again with a new key.

A review with picks needs Verify it's you, even from a trusted
desktop. A review without picks uses the ordinary computer confirmation. After
confirmation, the operation returns the ordinary `{generation, noop, pin_digest}`
result. The generation reports `installed_by: "person"` and uses the `review-…`
id as its `card_id`.

## Install review v2

Apps prepare, read and approve an install by review id. The operations are
admitted from the local operator route (including the trusted desktop), a
paired desktop (`app`) and a paired phone (`phone`), never from a route acting
as a Fonso or an automation flow. A local `ck` session on the unscoped `Direct`
route is also admitted without a trusted Desktop assertion. Apply still goes
through Verify it's you.
A review lives only on the computer that prepared it; another
computer answers `review_unknown`. See the
[served samples](../test-vectors/catalog-review-v2/).

`catalog.review_prepare {change, review: "v2", replaces?, accepts?}` takes one change:
`{add: {name, version?}}`, `{update: {name, version}}` (or a GitHub skill's
`{name, commit, content_sha256}`), `{remove: {name}}`, or
`{approve_here: {name, version}}`. The unscoped local `Direct` route can also
send `{update: [{name, version}, ...]}` for 1–16 distinct installed selected
catalog roots. Paired desktops and phones cannot prepare, read or apply those
reviews. The array form returns the first requested root as `subject` and
`update.package`; `packages`, `sections`, `update.rows` and use counts cover the
whole change. It resolves,
verifies and checks the change with the same machinery as
`catalog.install_target_set`, for every package kind, and never prompts or
writes the selection, a pin, a grant, a generation, or trust and status state.
Verified blobs may stay in the local content-addressed cache. The review is
stored in a machine-local table outside the journal, cleared when this computer
adopts a registry store copied from another machine. The reply is
`{state: "review", review_id, review_digest, expires_at_ms, complete,
change, requested_by?, subject, packages, sections, picks?, needs?, sources,
update?}`:

- `subject` is `{name, version, kind, summary, title?}`. Only the subject carries
  the optional manifest title, including for a remove review.
- `packages` has one row for each package the change brings, changes, keeps
  or removes: the edited root, its dependencies and the packages leaving the
  selection, sorted by name. Each row is `{name, version, kind, status:
  added|updated|present|removed, from_version?, parents, publisher: {scope,
  fingerprint, first_party?}, summary, bundled_skills?}`. `first_party` is `true` only for a
  key certified by the pinned CortexKit root; absent means it is not. GitHub
  skill rows carry `source: "github"` and `content_sha256` instead of a
   publisher. A removed catalog package uses its held verified manifest;
   preparation refuses if that manifest is missing. A plugin row, including a
   dependency, lists up to 64 bundled skills as `bundled_skills: [{name, path}]`,
   sorted by archive path. The member is omitted if there are no bundled skills
   or the row is for removal. `review_digest` covers it as part of the row.
- `sections` has one entry per consumer module, in module-id order. A
  consumer that serves v2 gives `{module_id, label, facts}`, where each fact
  carries `{package, version}`; the flow consumer's facts are
  `{package, version, status, flow}` and each flow's `source` is
  `{language, bytes, sha256, source_ref}`. A consumer that answers the old
  shape gives `{module_id, label, text, packages: [{package, version}]}` with
  its exact `card_section` text.
- `picks` carries the consumer's sections, each with its `{package,
  version}`, or with `packages: [{package, version}, ...]` when one question
  covers several plugins and the app accepted that (see below). `needs` rows are `{provider, resource?, consumer, connect_ref,
  package, version}`.
- `sources` lists `{source_ref, package, version, language, bytes, sha256}`
   for each script a consumer named. `source_ref` is opaque and belongs only to
   the review that issued it; the archive member stays inside Entorhinal.
- For an update, `update` is `{package, rows: [{package, from: {version,
  archive_sha256}, to: {version, archive_sha256}}], used_by, used_by_total,
  truncated}`. A GitHub skill's `from` and `to` are `{version, content_sha256}`,
  with the commit as `version`.

`accepts` lists the optional review features the app can show: up to 16 distinct
names of 1–64 lowercase ASCII letters, digits, `_`, `-` and `.`. Unknown names are
ignored; anything else refuses `invalid_params`. Apply rechecks use the options
from preparation. Automatic updates and hires accept no app features. The
features are:

- `flow.growth_text`: display text on `flow.update.access.growth[]` entries.
  The compact/v2 consumer check always advertises it to Automations, but the
  app sees this text only if it opted in. Text is allowed on `op_added`,
  `op_mutate`, `op_model_spend`, and `delegate_added` entries. It must not be
  blank or exceed 200 Unicode scalar values, and must not contain controls,
  line separators, or bidirectional formatting characters. Entries are sorted
  and unique by `(kind, item)`. Invalid text refuses `consumer_contract_violation`
  with `detail.field: "card_facts.update"`, even if the app didn't opt in.
  Changes to the text change the review digest; if apply returns a replacement
  review, its text is shown only when the original review opted in.
- `flow.template_text`: extends `flow.growth_text` to `template_changed` rows.
  The optional `text` uses the same 200-character limit and contains complete
  sentences. `catalog-review-flow-template-text/v1` advertises support.
- `flow.template_words`: extends `flow.template_text` with an optional `words`
  list of up to 32 shared cause phrases, each naming its `module`. `text` remains
  the English fallback. `catalog-review-flow-template-words/v1` advertises support.
  The template features have no effect without their prerequisites. Entorhinal
  sends them to Automations only for flow updates that opt in. It preserves
  negotiated text and phrases unchanged and includes them in the digest. It
  validates but discards unsolicited template text and words.
- `package.changelog`: publisher-supplied release notes on `packages[].changelog`
  for added and updated packages. The object contains `source: "publisher"`,
  `entries: [{version, changes}]` in newest-first order, and `earlier_missing`.
  Installs show only the selected version. Updates can show several versions,
  up to 20 per package and 32 KiB of changelog JSON across the review.
  Missing or invalid `CHANGELOG.md` files are ignored, as are legacy files
  referenced by a package body, such as a persona prompt named `CHANGELOG.md`.
  Notes are display-only and do not change the review digest or access checks.
- `picks.packages`: one pick section about several plugins. A caller without it
  gets one section for each plugin. Fonsos' install cards never accept it.
  Unlike `flow.growth_text`, this feature is sent to consumers only for reviews
  that opt in.
- `picks.grant`: permissions that the app shows and signs; see
  [Signed permissions](#signed-permissions-in-a-review). Consumers are asked for
  them only while Approvals (`cingulate`) declares `option-grant/v1`.

`complete` is false when a required consumer check was skipped or unavailable;
an incomplete review cannot be applied. `review_digest` binds the canonical
review, the proposing Fonso and any hire identity and project, the exact
manifest and archive digests, the base pins and the identities of those
installations, the resulting pins, and the full `used_by`
digest, including rows not displayed. Review handles, expiry and connection
references do not change what is approved. A provider-only need may disappear
after a connection, but a new or changed need requires a new review. A review
expires ten minutes after it is prepared. Before a review is returned, every
script a consumer names must be the executable (`body.script` or `body.module`)
in the signed `ck.json` with the same SHA-256 and size listed in `files`;
otherwise preparation refuses `consumer_contract_violation` with the package
in `detail`. A script over 1 MiB or a consumer reply (including a refusal) over
1 MiB of canonical JSON refuses
`review_too_large`, and so does a whole review over 2 MiB; both name the
packages in `detail.packages`. `replaces` names a current review of the same
change and requester, which is invalidated at once; a review already
replaced refuses `review_replaced` with the newer `review_id` in `detail`,
and a different change refuses `replace_mismatch`. A review with a pending
apply refuses replacement with `review_applying`; try again after it settles.

`catalog.review_get {review_id, accepts?}` returns the stored review. Apps use it
for a proposal's review too. If the review has a pick section with `packages` or
`grant` and `accepts` doesn't list `picks.packages` or `picks.grant`, it refuses
`review_requires_newer_app` with the missing name in `detail.feature`. With no
`flow.growth_text` in `accepts`, it omits that optional text. Template text and
words likewise require their respective names and prerequisites in `accepts`. With no
`package.changelog` in `accepts`, it omits publisher notes, even if prepare
included them. Neither omission changes the stored review or its digest.
`catalog.review_source {review_id, source_ref,
offset?, length?}` returns `{bytes, offset, total, sha256, language,
expires_at_ms}` in chunks of at most 1 MiB, from the verified archive, which
is hashed again on every read; a member that no longer hashes to the
review's value refuses `source_mismatch`. `catalog.review_compare
{review_id, package}` returns the `catalog.update_preview` comparison between
that update row's exact `from` and `to` archives. Source and compare refuse
replaced or expired reviews before opening blobs. Compare reports the reviewed
package's stored use total even when the displayed list was clipped.

On a paired phone, apply only with
`catalog.review_apply_checked {request_key, review_id, review_digest, selections?,
grant_containers?}`.
It accepts installs, updates, and `approve_here` on the same routes as prepare.
A new approval always asks for Verify it's you on the asking device, unless signed
permissions already prove it (see below); it does not rely on the
daemon's operation policy, which can skip prompts at some safety levels. Paired
Desktop's prompt still names the target and asking devices. Do not fall back
to `catalog.review_apply` if an older computer lacks the checked operation.
Publisher notes are never shown on approval cards. A `review_changed` reply
from checked apply omits them; unchecked apply keeps the prepare opt-in.

On a computer, `catalog.review_apply {request_key, review_id, review_digest,
selections?, grant_containers?}` keeps its existing Verify it's you checks, including the trusted local
Desktop's one-press path for eligible CortexKit installs and updates. An update
of one or more packages is eligible when every changed release is certified by
CortexKit and keeps its publisher, no package joins or leaves the install set,
the person picks nothing, no sign-in is needed, and each package's module reports
that access stays the same. Updates of skills, third-party packages and packages
without that report always ask. The prompt names the update, for example
"Update Sentry from 1.0.0 to 1.0.1?" or "Update 3 packages?". Removal stays on the
computer and uses `catalog.review_apply`. For every stored review a phone sends
to `catalog.review_apply`, the server refuses `use_review_apply_checked`.
`catalog.review_apply_checked` refuses removal reviews on every route with
`invalid_params` and `detail.field: "review_id"`. Neither wrong-operation
refusal binds the request key.

Both apply operations refuse a review with `requested_by`
(`review_bound_to_proposal`), a replaced or expired one, a digest that is not
the review's (`review_changed`), and selections that do not match its picks
(`pick_invalid`). It prepares the review again; if the digest differs, it
stores the new review as the replacement and refuses `review_changed` with
it in `detail`, without Verify it's you. After Verify it's you, apply checks
everything again. Installs, updates and removals save the change to the
fleet's install selection, as `catalog.install_target_set` does.
A route that closes during the post-confirmation checks cancels the apply.
A local transaction checks the
review's currentness before committing. For a hub write, current at commit
means current when the write was sent: the computer records its authorization
before the first append and honors it when settling a late reply. A definitive
refusal from the hub closes that authorization without waiting for a retry.
Success is `{state:
"applied", generation, pin_digest}`. The generation's `card_id` names the
install proof consumers read through `catalog.card_status`, from the same v2
check as the approved review. `request_key` is
bound to `(review_id, review_digest, selections, grant_containers)`; another
binding refuses `request_key_conflict`, and the same key returns the same reply. A refusal
before the write is final for that key; an uncertain write leaves the attempt
`pending`, and the same key resumes it. A committed result is recoverable from
its receipt without a new prompt.
If a consumer is unavailable before the write, apply returns
`consumer_unavailable` with `detail.retryable: true`. That key is finished:
prepare a new review and apply it with a new request key.

`catalog.review_status {request_key}` or `{review_id}` returns `{state:
pending|applied|refused|unknown, generation?, code?}` for that attempt only;
the pre-write refusal above reads `{state: "refused", code: "consumer_unavailable"}`.
Attempts are kept for 30 days after their last update. `catalog.installed` and
`catalog.installed_watch` are also open to a paired desktop, so an app can
follow readiness on each computer.

### Signed permissions in a review

With `picks.grant` accepted, a pick section can carry the consumer's `grant`
unchanged: `{issuer, fleet_id, computers, issued_at_ms, deliver_until_ms,
expires_at_ms, access, records: [{grant_id, holders}], subject_names?}`. It says
which holder stands behind each option and what the holder would be allowed. The
app builds nothing itself: it asks for the records of the ticked options, signs
them, and sends them with the apply. See the
[served samples](../test-vectors/catalog-option-grants-v1/). The capability
`catalog-review-picks-grant/v1` announces all of this.

Every check mints new `issued_at_ms`, `deliver_until_ms` and `grant_id` values, so
`review_digest` leaves out those three and covers the rest of the grant, names
included. `picks_digest` leaves out the whole grant. All grants of a review
together take at most 256 KiB of canonical JSON, beside the 2 MiB for the rest of
the review; more refuses `review_too_large` with `detail.field: "grant"`. A
`grant_id` belongs to one review for good: a consumer that offers one from an
earlier review is refused `consumer_contract_violation`.

`catalog.review_picked_grants {review_id, review_digest, selections}` returns
`{review_id, review_digest, selections, selections_digest, signatureList, grants}`
on the same routes as `catalog.review_get`. It writes nothing, so an app can call
it after every tick. `grants` has one `{section, grant_id, record_b64url,
payload_b64url, card, signing: "check"}` for each record with a ticked option, in
the order of the sections and of each grant's `records`; it is empty if nothing
ticked needs a permission. The records come from the grants the review showed.
`card` is the rendered permission: Fonso names come from this registry
(`name_source: "directory"`), computer names from the fleet's member names
(`"paired"`), and subject names from the consumer's `subject_names` (`"guard"`);
an id without a name reads `"unknown"`. `signatureList` is true if Callosum and
every issuer in the review declare `signature-list/v1`, so that one signature
over the list of records will do. It is false if the daemon's module list can't
be read. `selections_digest` is the SHA-256 of the canonical selections.
Refusals are `review_unknown`, `review_expired`, `review_replaced`,
`review_changed`, `review_incomplete`, `pick_invalid`, and `reply_too_large`
above 1 MiB.

Both apply operations take the signed permissions as `grant_containers:
[{section, grant_id, container_b64url}]`, at most 1 MiB. There must be exactly one
for each record of the ticked options, with the record and payload bytes
unchanged, and none otherwise. Anything else refuses `grant_containers_mismatch`
before any check, prompt or install.

The signatures take the place of Verify it's you if all of this holds:

- every package the change brings in is certified by CortexKit;
- `callosum.fleet_keybook_read` answers now, and each container verifies against
  a device in its `devices` that is registered and not removed;
- none of the permissions was used by an earlier approval.

In every other case, and when nothing is signed, apply asks as usual.

The install and the signed permissions are saved together, and the review's
`grant_id` values are used up in the same transaction. A second approval with one
of them refuses `grant_id_used`. Only after that does Entorhinal hand the
permissions to Approvals with `fleet.record_publish`, so a failed install allows
nobody anything. If Approvals already has a permission from another device, that
container replaces the saved one. If it can't be reached, the install stands,
`catalog.card_status` adds `grant_publish_pending: true`, and sending the same
apply again publishes the permissions without a prompt.

### Approving a selected release on this computer

When a selected release or one of its dependencies shows `approval_here:
"needed"`, use `catalog.review_prepare` with `change: {approve_here: {name,
version}}` to review approval on this computer. The subject is the named
release. Its package rows and those of its dependencies are `present`; only
the rows that need approval get `approval_here: "needed"`. The review shows
consumer sections as for other present packages, with no `update`, `picks`,
or `needs`. If that version is not selected or none of those packages needs
approval, prepare refuses `approval_not_needed` with `detail: {name, version}`.
A package that this computer leaves out of its install generation, for example a
flow with no consumer here (`no_consumer`), needs no approval on it. Its row omits
`approval_here`, apply records no approval for it, and it doesn't make the review
incomplete. If every package still to approve is left out, nothing could be checked
for approval and the review is incomplete.

Apply with `catalog.review_apply_checked`; local operator and paired Desktop
routes can also use `catalog.review_apply`. The app shows the target computer.
A new approval always asks for Verify it's you on the asking device, even on trusted local
Alfonso Desktop. The client sends neither `confirm` nor `selections` for this
kind of review. The digest binds the target computer and the exact
package identities (name, version, manifest and archive digests) to approve. Apply
refuses `review_changed` if the selection changes. If the selection changed
or the release no longer needs approval, the refusal does not include a
replacement review. After a lost reply, check `catalog.review_status` on the
target using the same `request_key`. Replay returns the existing outcome
without another prompt on a route and operation that allow the review's kind.
If the review has been purged, the checked operation and both phone apply paths
refuse `review_unknown`; status can still report a retained attempt.

Success has the ordinary `{state: "applied", generation, pin_digest}` shape.
Apply records approval only for the marked packages, in one local transaction
without changing the fleet selection or writing to the journal. This computer
then retries preparing its install generation. Approval of a shared dependency
applies to the exact release, regardless of which root's review listed it.

Consumers get the v2 check as `catalog_consumer.check` with `review:
"compact/v2"`. The result's top-level `flows` or `facts` identifies a v2 reply;
the consumer does not need to echo `review`. Automations returns `flows`, one entry `{name, version,
status, flow}` for every requested flow, with no script text and
`source: {language, member, sha256, bytes}`; for an updated flow it also returns
`flow.update` with before/after rows (possibly empty) and a non-negative integer
`from_version` for the runtime flow revision, not the package version. Service
Connections and other typed non-flow consumers return
`facts`, one entry per added package, each with `package` and `version`.
`[]` is a checked "none". A missing or unrequested entry is
`consumer_contract_violation`. A v2 flow entry has `status` and a reference
source with `member`, `sha256` and `bytes`; malformed reference-shaped entries
are contract violations. A flow consumer that omits `flows` or includes inline
`flow.source.text` answers the old shape and
refuses `consumer_unavailable` with `reason: "review_v2_unsupported"`; any
other consumer's old-shape `card_section` becomes its text section. A bounded
`review_too_large` refusal from a consumer keeps its `detail.packages`.

In a v2 plugin reply, `connector: null` means the package adds no service
connection. Each fact's `needs` belongs to that fact's package and version.
The v2 reader ignores top-level `needs` in these replies; that list is for
compatibility with old readers. Old-shape plugin replies still use top-level
`needs`. If a plugin entry carried `replaces`, its fact must carry `update`
with `from_version` equal to `replaces.version`. An absent or null `update`, or
a nonmatching `from_version`, returns `consumer_contract_violation` and no
review is stored. For entries without `replaces`, `update: null` is still valid.

A hire's review comes from `catalog.hire_prepare {…, review: "v2"}` and is
approved through `agent.create`, not `catalog.review_apply`. A hire proposed
by a Fonso names that Fonso in `requested_by`, as does a v2 review on
a Fonso's `catalog_install` card (see below). When the server is configured
to retire legacy reviews, the old install-target
review and approval, old hire reviews and unfinished old-card approvals refuse
`review_required`.

## Hiring with a catalog persona

Prefrontal calls `catalog.hire_prepare {package, version?, project_id?,
workspace_id?, request_key, agent_id?}` before showing the review in a hire ask
or in the desktop app. In either review version, send exactly one of
`project_id` for a project hire or `workspace_id` for a workspace head. Sending
neither or both refuses `invalid_request`; an unknown workspace refuses
`not_found`, as in `agent.create`. A non-persona root refuses
`kind_not_allowed` with `detail: {field: "spec.package", name, kind}`.
Entorhinal resolves and fetches its closure, checks it with consumers using the
new Fonso's id, and returns the computer install review shape plus `agent_id`.
It records the review without creating a Fonso or installing pins. If no id
is supplied, Entorhinal draws a random one. An identical request replays the
saved review while it is valid. For a fresh review, use a new key and pass the
same `agent_id` so consumer facts refer to the same Fonso. An id already
used by any Fonso, including a retired one, refuses `agent_id_taken`.

The hire ask itself grants no publisher trust. A third-party package still needs
the computer's approval, which is recorded when the person approves on that
computer. Root-certified CortexKit packages need no approval.

With `review: "v2"` and `requested_by: {agent_id}` (the proposing Fonso),
`catalog.hire_prepare` returns the [install review v2](#install-review-v2)
shape plus `agent_id` instead, stored with `requested_by` and bound to the new
Fonso's id and placement. Approve it with `agent.create` and
`install: {review_id, review_digest, selections?, requested_by: {agent_id}}`:
the requester, `agent_id` and placement must match the review. The same
rechecks as `catalog.review_apply` run, a changed review refuses
`review_changed` with the new review in `detail`, and the hire card is the
approval, so there is no device prompt.
The persona root records `installed_by: "hire"` with the v2 `review_id` as
its `card_id`. A server configured to retire legacy reviews refuses the old
`approval` and `ask_id` forms with `review_required`.

When a person hires from their app without a proposing Fonso, Prefrontal
relays the request. Send `catalog.hire_prepare {…, review: "v2"}` without
`requested_by`; the reply omits it too. Approve with the usual `agent.create`
fields and `install: {review_id, review_digest, selections?}`, without
`requested_by` or an `approval` marker. Including or omitting `requested_by`
against the review's binding refuses `invalid_request`. As for legacy app
approval, this computer must confirm a review with picks or packages that are
not root-certified. An approval records `installed_by: "person"` on the
persona root and uses the v2 `review_id` as its `card_id`.

Only `reserved:prefrontal` can call `agent.create` with an install. In either
review version, send the reviewed `project_id` for a project hire, or send
`role: "workspace_head"` and the reviewed `workspace_id` without a `project_id`
for a workspace hire. A binding mismatch refuses `invalid_request` without
creating the Fonso or installing pins.

For an original-format review, send the usual create fields and
`install: {review_id, review_digest, approval, selections?}`. Use
`approval: {ask_id: "…"}` when the hire ask carries the person's approval, or
`approval: {app: true}` when the person pressed Approve in the desktop app.
Existing callers can still send `install.ask_id` instead of `install.approval`;
exactly one must be present. If `agent_id` is supplied, it must match the review.

Entorhinal checks the closure, consumer facts and picks again before creating
anything. On `review_changed`, show the replacement review from `detail` and
ask for approval again. On `review_expired`, start with a fresh prepare key.
An ask approval needs no separate Verify it's you. App approval needs a
computer confirmation only if the review has picks (`presence: true`), even
from a trusted app. A declined confirmation creates no Fonso or pins.

The shared install-target write commits first (recording the pins, generation,
and review approval). A second shared write then creates the Fonso identity
(and claims its residence on a hub), re-checking the exact persona at its own
log position. If the second write fails transiently, retry the same
`agent.create` arguments and key to resume. The successful create reply adds
`install: {state: "installed", package, version, generation}`. An ask approval records `installed_by: "hire"` and the
ask id as `card_id`. App approval records `installed_by: "person"` and the
review id as `card_id`. For consumer facts and selections, pass the **review
id** to `catalog.card_status` in either case.

As with other installs, prefetch must finish before the generation is ready
for Prefrontal to activate. A prefetch failure leaves the identity and pins
installed, but the generation is not ready. An identical create retry runs
prefetch again.

#### Create-with-install errors

Treat the codes below as final for the submitted hire, or retry with the
**same arguments and request key** as indicated. Codes that can occur after
the identity write belong in the retry group even if they can also occur
earlier. For `request_key_conflict`, retry only the original arguments for
that key; submitting the conflicting change again cannot resume an install.
If the pin write keeps failing on retry after the Fonso was created, it
remains created without the persona's pins; Prefrontal can see that from
`agent.resolve` together with the missing generation.

| Disposition | Codes | Meaning |
|---|---|---|
| Final: nothing created | `caller_forbidden`, `flow_scope_not_admitted` | The route cannot start this hire. |
| Final: nothing created | `invalid_request`, `invalid_request_key`, `request_key_required`, `invalid_name`, `invalid_tag`, `invalid_role_shape`, `name_conflict`, `not_found`, `unresolved_workspace`, `invalid_supervisor`, `agent_project_taken`, `agent_id_taken` | The request, name, Fonso id, or placement failed validation. |
| Final: nothing created | `review_changed`, `review_expired`, `pick_invalid`, `operator_declined` | The review, selections, or person's approval does not authorize creation. |
| Final: nothing created | `consumer_refused`, `consumer_contract_violation`, `card_facts_too_large`, `card_picks_too_large` | A consumer refused the closure or could not supply a valid review. |
| Final: nothing created | `resolution_failed`, `resolution_limit`, `package_not_found`, `no_matching_version`, `version_unknown`, `range_invalid`, `version_invalid`, `range_conflict`, `dependency_cycle`, `body_ref_missing`, `kind_mismatch`, `kind_not_allowed`, `delegate_missing`, `delegate_ambiguous`, `version_revoked`, `version_tombstoned` | The shared resolver or verifier refused the recomputed closure before creation. |
| Final: nothing created | `name_invalid`, `name_not_canonical`, `name_kind_mismatch`, `signature_invalid`, `key_unknown`, `key_revoked`, `key_not_valid`, `record_mismatch`, `archive_invalid`, `archive_too_large`, `manifest_too_large`, `path_invalid`, `path_too_long`, `path_not_ustar`, `manifest_invalid`, `capability_name_mismatch`, `files_mismatch`, `flow_id_mismatch`, `digest_mismatch`, `json_too_large`, `status_invalid`, `status_terminal`, `feed_rollback`, `statement_invalid`, `key_conflict`, `key_reused` | The shared verifier refused registry content before creation. `record_invalid` is listed below because it also comes from the hub writer. |
| Retry with the same request | `consent_pending`, `install_review_pending`, `operator_confirmation_busy`, `operator_presence_unavailable`, `consumer_unavailable`, `catalog_timeout`, `entropy_unavailable` | Try again after the pending work or unavailable check clears. |
| Retry with the same request | `scope_unmapped`, `registry_unknown`, `registry_changed`, `registry_not_allowlisted`, `registry_url_invalid`, `registry_redirect_invalid`, `registry_redirect_limit`, `registry_http_error`, `registry_transport`, `registry_timeout`, `publish_unavailable`, `status_key_unavailable`, `status_unavailable`, `status_sequence_conflict`, `feed_after_unavailable`, `cortexkit_root_unavailable` | Registry configuration, network, or service failures; retry the original request once the cause is fixed. |
| Retry with the same request | `activation_gap`, `authority_not_cut_over`, `store_from_another_machine`, `store_unavailable`, `store_error`, `storage_error`, `identity_log_contended`, `identity_log_enabling`, `identity_log_stalled` | The registry or identity writer is unavailable or not ready. |
| Retry with the same request | `hub_not_ready`, `hub_unavailable`, `hub_sql_timeout`, `hub_membership_stale`, `hub_bucket_reset`, `hub_write_superseded`, `hub_write_unsettled`, `head_moved`, `revision_moved`, `epoch_key_unavailable`, `credential_unavailable`, `vault_unavailable`, `writer_unknown`, `residence_create_episode_closed`, `record_invalid`, `record_too_large`, `payload_too_large` | A hub failure may have interrupted the create, its residence claim, or the pin write. |
| Retry with the same request | `request_key_conflict`, `invalid_params`, `invalid_reply`, `encode_failed`, `consent_lost`, `plan_stale`, `plan_not_ready`, `plan_failed`, `invalid_transition`, `card_changed`, `role_mismatch`, `kind_slot_taken`, `gone` | Entorhinal could not use the saved approval, finish writing the pins, or return the reply. These codes do not prove that the identity is absent. |

If an unlisted backend error occurs, retry conservatively with the same
request; do not assume nothing was created.

## Removing a package

`catalog.agent_remove_preview` and `catalog.agent_remove` are retired. Both
refuse with `operation_retired`. Removal now goes through
`catalog.remove_from_all_preview` and `catalog.remove_from_all`.

Send `catalog.remove_from_all_preview` with `package` from a `Direct` route
(the preview also admits reserved routes). It returns a plan with `uses`,
`project_resets`, `leaving`, and `plan_digest`. A name that is not an
installed root refuses `not_a_root`. If a surviving root requires the
package, the preview refuses `package_required` and returns the requiring
package names in `detail.required_by`.

To remove, send `catalog.remove_from_all` with the same `package`, the
`plan_digest`, and a `request_key`. The computer asks for Verify it's you
before committing. The write refuses `operator_approval_stale`
if the plan changed; fetch a fresh preview and confirm again. A removal whose
leaving packages are still in use refuses `package_in_use` with the users in
`detail`. A removal is a replacement generation: consumers remove their old
work and acknowledge even when the new closure is empty. See the [served
samples](../test-vectors/catalog-remove-v1/).

Removal does not use or create a publisher grant. A `catalog.install_target_set`
edit with `remove` entries still changes the computer-wide install target.

## Fonso tools and consumer protocol

The install tool is on `tool-provider/v1`, not a management alias. Every Fonso role
may install only for its own daemon-stamped identity. Worker scopes, flow scopes,
unowned scopes, nondelegating runs, terminal Fonsos and claims held elsewhere are
refused by the existing agent-tool admission rules. Caller/role arguments grant
no authority.

- `catalog_install {package, version?}` installs an `@scope/name` for the calling
  Fonso. Give an exact `version` or omit it to select the newest eligible stable
  release. Prereleases require an exact `version`.
  The caller, package and version (or its absence) identify one plan. Call again
  with identical arguments to resume preparation or an unanswered card without
  starting a second plan or raising a second card.
  A final refusal ends the plan and adds an audit row: the card was declined, expired
  or lost, or what it approved had changed by the time of the install. The next call
  with the same arguments then makes a new plan with a new card. A plan stays open
  while the outcome of its install is unknown. A plan that needed no question asks
  after all if `/agent_requests` is no longer `no_question` when it is resumed.
- The background job refreshes every involved scope's authenticated status feed,
  enumerates bounded candidates, verifies records/manifests/archives through
  `verify_version`, publishes verified archives to the blob store, and runs the
  pure local resolver. It never holds a store write lock across network requests.
  There are at most 256 package names and 1024 verified candidate versions per job.
- The call waits for preparation and, when ready, raises a consent card and waits
  for the answer unless a publisher grant already covers the installation.
  At the deadline it returns `preparing` (with the package and
  requested version, if any) or `waiting_for_approval`. Terminal replies are
  `installed` (with package, exact version and generation ID), `declined`, or a named
  refusal. Approval binds exact closure digests, the base pin digest and the
  consumer text. Both base pins and held closure status are revalidated inside
  the shared writer transaction (`plan_stale`).
- Machine-local `catalog_prepared` stores verified metadata, capability ceilings,
  moves and checked consumer sections outside replay/export. A consumer may also
  supply a `card_facts` object (at most 16,384 canonical JSON bytes), stored with
  its section and readable through the machine-local `catalog.card_status {card_id}`
  proof query.

Consumer discovery reads the installed module catalog, then opens the running,
ready modules' `catalog-consumer` internal service. Each kind capability declares
exactly that kind; no marker means no ownership of that kind. All installed,
enabled consumers of a needed kind must participate. A consumer that is not
running, ready or routable refuses `consumer_unavailable` with the module named.
For absent or disabled modules, see the
[computer-wide applicability rules](#computer-wide-roles-plugins-and-abilities).

Alongside each kind capability (the `ck-catalog-consumer-<kind>/v1` declaration
that claims a package kind), a consumer must declare in its manifest's
`provides` list this exact `internal_service` provider role for the
`catalog-consumer` service:

```json
{"role":"internal_service","service_id":"catalog-consumer","transport":"bulk","agent_facing":false,"operations":["catalog_consumer.check","catalog_consumer.prefetch"]}
```

The service id has no identifier grammar and is compared by exact bytes. Entorhinal
uses one `catalog_consumer::SERVICE` constant for routing and fake consumer roles.
A running, ready consumer that declares a needed kind without the role refuses
`consumer_unavailable` before route open, with detail `{module, reason: "role_not_provided"}`.
An approved generation cannot become ready or activate while the required role
is missing. With a live catalog watch, background retries wait for a catalog
change or a local commit instead of polling for the missing role. If the daemon
refuses a route that discovery does attempt, Entorhinal preserves the daemon's
original route refusal code and detail.

- `catalog_consumer.check {plan_id, packages, agent_id?, connect_ref?}` receives only that consumer's kinds,
  with exact pin identities, publisher fingerprint/trust and verified capabilities.
  Review checks carry `connect_ref`, but no `install_id`. Checks outside review
  preparation (such as reconciling another computer's selection) omit it.
  A review check also carries already-installed direct or transitive
  dependencies of the added packages sent to that consumer, limited to kinds
  it declares. For example, an added persona layer can resolve `body.extends`
  against its installed base. Each present entry carries the usual payload
  identifying the exact installed bytes, plus `status: "present"`; absent
  `status` still means added. The exact pins are covered by `review_digest`.
  Present entries don't add packages to the edit or contribute consent text,
  card facts, picks or connection needs. The consumer verifies them against
  the installed versions and refuses a mismatch.
  Consumers declaring `ck-catalog-consumer-check-replaces/v1` in their
  manifest's `capabilities.provides` receive `replaces` on added entries that
  update an installed package, in both the ordinary check and `compact/v2`.
  This member is absent on first installs, on `status: "present"` entries, and
  in every request to consumers without the capability. `replaces` has the
  same shape as a package entry, using the exact prior pin from the fleet
  install lock (the review's `from`), not a consumer's guess at the previous
  release. For signed packages it includes `kind`, the raw `ck.json` digest as
  `manifest_sha256`, and `archive_sha256`, which the consumer can use with
  `catalog.read_member`. GitHub skill pins keep their GitHub source shape.
  See the [request and refusal samples](../test-vectors/catalog-consumer-replaces-v1/).
  Flow reviews keep their existing behavior: v2 includes present flows in the
  review closure, and compact persona reviews can include inherited present
  flows. Automations can return their structured `flows` entries even when
  there are no added flows; a present-only flow check may omit `card_section`
  or return an empty string.
   The reply is `{ok:true, card_section:"human text", card_facts?, card_picks?, needs?: [{provider, resource?}], flows?: [{name, version, flow}]}` or
   `{ok:false, refusals:[…]}`. For a replacement, an opted-in consumer can
   return a `{package, reason}` refusal item. `reason` starts with the code and
   can include human-readable detail after a colon. `replaces_mismatch` means its
   installed record does not match the offered pin and refuses the review with
   `consumer_refused`. `replaced_package_unavailable` means the consumer could
   not read the prior `ck.json`; it yields retryable `consumer_unavailable`.
   A failed prepare stores no review; a failed pre-write apply closes that key
   so the app can retry with a new one. Except for the
   present-only case above, a non-string or blank
    section or malformed `needs` is `consumer_contract_violation`, naming the module.
    Each provider is a non-empty string of at most 128 UTF-8 bytes.
    If present, `resource` must be a non-empty string of at most 2,048 UTF-8 bytes
    with no control characters. It must be an `https://` URL, or an `http://`
    URL with a loopback host (`localhost`, `127.0.0.1`, or `[::1]`). Omit the
    field for providers that do not need a server address; do not send `null`.
   Only a module declaring `ck-catalog-consumer-flow/v1` can include `flows`.
   Every entry must match an exact name and version in the packages sent to
   that module, with no duplicate pairs. The `flow` object has this shape:

   ```text
   {title: string, purpose: string, explanation: string, runs: string,
    can_read: [string], can_change: [string],
    extra: [{label: string, value: string}], warnings: [string],
    source: {language: string, text: string}}
   ```

   `can_read` and `can_change` are never empty: a consumer with nothing to
   report sends `["Nothing"]`. An empty array, or any empty or
   whitespace-only string inside either list, refuses with
   `consumer_contract_violation` naming the module. `extra` and `warnings`
   may still be empty arrays.
   All entry fields are required and no unknown fields are allowed at any
   level of an entry. Each `{name, version, flow}` entry takes at most 16 KiB
   in canonical JSON. A malformed, oversized, duplicate or unrequested
   entry, or `flows` from a module without the capability, refuses with
   `consumer_contract_violation` naming the module.
   Keep the reference and connection status out of `card_section`, `card_facts`,
   `card_picks`, and `flows`; those fields describe what the person approves.
   The computer-wide install generation's check (not review checks) also
   carries `skip_codes: ["module_off"]`. A consumer may then answer
   `ok: true` with a top-level
   `skipped: [{package, version, code: "module_off", module}]` for packages
   that need a module turned off on this computer, instead of refusing the
   whole set. Each entry has exactly those four members. It must name a
   package and version sent to that consumer, at most once, and the package
   must be newly added here: no version of it may be in this computer's
   active install generation. Leaving out an installed flow, present or
   updated, would make its consumer remove it with its state and approvals,
   so a turned-off module's installed flows stay installed and can't run.
   `code` must be
   one of the request's `skip_codes`, and `module` a non-empty module ID of at
   most 128 bytes with no control characters. Any other entry, or a
   non-array `skipped`, refuses with `consumer_contract_violation` naming the
   module and `field: "skipped"`. An empty array is the same as no `skipped`.
   A request without `skip_codes` accepts no entries. See the
   [request and reply samples](../test-vectors/catalog-consumer-skipped-v1/).
- `catalog.read_blob {sha256, offset, length}` is available only to a daemon-stamped
  module that declares a catalog-consumer kind capability. It returns
  `{bytes, offset, total}`, where `bytes` is standard base64; requested `length` is
  `1..=1,048,576`, and a valid request is clipped at EOF. An empty `bytes` value is
  returned only when `offset` is exactly the blob length. Refusals include
  `catalog_consumer_required`, `blob_request_invalid`, `blob_unknown`, `blob_corrupt`
  and `blob_io` (malformed request fields are `invalid_params`). Fetch `ck.json` by
  its `manifest_sha256` and verify the returned bytes independently.
- Consumers read member files through `catalog.read_member {archive_sha256, path,
  offset?, length?}`, which checks each file against the manifest inventory before
  serving it. A consumer that keeps its own copy of an archive may instead fetch it
  with `catalog.read_blob` and parse it itself. It then repeats the client checks of
  ck-catalog-v1 §5 before storing anything: a strict archive parse, every listed
  file's SHA-256, and an embedded `ck.json` identical to the pinned manifest. A
  failed check is reported as a prefetch refusal (for example `archive_invalid`).
  For `catalog.read_member`, the same admission,
  archive tombstone refusal, and chunk format apply; `offset` defaults to `0` and
  `length` defaults to `1,048,576`. The archive must already be in the verified
  blob store, but no plan or pin is required, so consumers can read it during
  `catalog_consumer.check`. Files other than `ck.json` must be listed in the
  embedded manifest inventory and match the listed SHA-256. `path: "ck.json"`
  serves the embedded manifest unless a local pin or prepared package for the
  archive records a different `manifest_sha256` (`blob_corrupt`). Consumers must
  also hash the returned manifest against the `manifest_sha256` provided in
  `check` or `prefetch`. An absent archive is `blob_not_found`;
  an unlisted path is `member_not_found` with `detail.field: "path"`; a corrupted
  archive or mismatched member is `blob_corrupt`.
- `catalog_consumer.prefetch {generation_id, packages, agent_id?}` returns `{ready:true}` only
  after durable caching and verification. A consumer that cannot load its packages
  answers `{ready:false, refusals:[{package, reason}]}`, which entorhinal reports as
  `consumer_refused` with `detail: {module_id, refusals}`, the same shape as a check
  refusal. Any other reply without `ready: true` stays `consumer_unavailable`.
  Every checked consumer must still be present with its checked kinds, and every
  current covering consumer must report ready. Otherwise the generation stays approved
  with the named error recorded on it and never becomes ready, so core cannot
  activate it; retrying the install (or remove) runs prefetch again without another
  card or pin write.

Both consumer calls carry the plan or generation's `agent_id` for a Fonso
target. Computer-wide calls omit the field. Consumers must accept and ignore
unknown members in `check` and `prefetch` params: Entorhinal may add optional
members, as it did with `agent_id`. The [served samples](../test-vectors/catalog-consumer-v1/)
include both request shapes and memory base dependencies with `root: false`.

The composite consent card is the one approval request the operator sees for an
install. It combines every participating consumer's card section into a single
generic-consent request to Cingulate, the module that shows consent prompts to
the operator: one fact per consumer, sorted by module id,
with a human label such as `Skills (prefrontal)` and exactly the
consumer's section text. The exact `consent.request` method/params envelope is
bounded to 1,310,720 bytes at prepare and again before requesting consent. An
oversized card fails `card_too_large`, naming its consumers; nothing is truncated.
No separate fact-count or field-length ceilings are invented.

Options are `approve_once`, `approve_always_publisher` and `deny`. Always-publisher
is offered only for installs, never for a closure containing root-certified
`@cortexkit` packages. It records one install-only, self-placement grant per
publisher, with that publisher's union of verified capability tokens as the ceiling.
Coverage is evaluated by the shared `coverage()` function, including mandatory
approval for scripts, and rechecked before commit. Fully covered closures without
install-card picks install without a card. Consent settlements are recorded before acknowledgement using the
existing consent coordinator; terminal retries replay the committed outcome once.

With the install review v2 cutover on, the `catalog_install` card also
prepares a v2 review of the same add with `requested_by` set to the calling
Fonso, carries its `review_id` in the card target, and on Approve runs the
same rechecks as `catalog.review_apply`; a changed review refuses
`review_changed` and installs nothing. The cutover is off in this build.

For `catalog_install` only, when Approvals advertises `card-words/v1`, the
check that prepares its card lists `card.words` in `accepts`. A consumer can
then supply `card_section_words` beside its English `card_section`: a `lines`
or `paragraphs` join, at most 32 parts per join and two levels deep. A pick
section can supply `words` for its label and for row labels keyed by option ID;
when `rows` is omitted, the row labels are shown as written. Phrases belong to
the replying module. Entorhinal takes these fields out before checking the plan
or hashing its picks. An older consumer that refuses the feature is checked
again without it. Missing or invalid words leave the whole card in English,
not the installation refused. App `catalog.review_prepare` checks and the
checks that confirm a previously approved plan do not ask for card words.

#### Install-card picks for automation packs

Alongside `card_section` and `card_facts`, the flow consumer can offer `card_picks`
as `{sections:[{key, kind, label, provider_module?, reads?, min, max, options:[{id,label}]}]}`.
`reads` is an opaque token, not display text. A fixed notice destination does not
need a picker section. A card can hold 1–16 sections and 1–500 options per section,
with at most 500 options across the card. Labels are plain text (up to 200 UTF-8
bytes) with no control characters, line or paragraph separators, bidirectional
formatting characters, or surrounding whitespace, the rule for catalog display
text; serialized picks take at most 256 KiB. Going over a size bound refuses
the plan as `card_picks_too_large` with `detail.field: "card_picks"`.

In a `review: "compact/v2"` check reply a section may also carry `note`: optional
plain text under the same rules as `label`. The review passes it unchanged in
`picks.sections[]`, and both the review digest and `picks_digest` cover it. A
bad note is refused as for a bad label (`consumer_contract_violation`, or
`card_picks_too_large` when over 200 bytes) with `detail.field: "note"`. A check
for a consent card refuses any `note` the same way, since Cingulate's card decoder
accepts no other section members; when a review v2 check backs an agent's consent
card, the card leaves the note out and keeps the same `picks_digest`.

A section in a `review: "compact/v2"` check reply may also carry `preselected`: a
non-empty array of at most `max` IDs from the section's own `options`, each once
and in the order of `options`. An app ticks these options when it opens the review,
and the person can change them. The list picks nothing by itself: apply checks and
stores only the submitted `selections`, and `ck packages` never submits the list.
The review passes it unchanged in `picks.sections[]`; the review digest and
`picks_digest` both cover it. A list that breaks these rules, or any `preselected`
in a check for a consent card, is refused `consumer_contract_violation` with
`detail.field: "preselected"`. The card for an agent's install leaves it out as
it does the note. Compact/v2 check requests always carry the sorted list
`["flow.growth_text", "picks.note", "picks.preselected"]` in `accepts`, with any
app-specific features added. Consumers that support `picks.preselected` can
therefore send `preselected` in a `compact/v2` reply.

A section in a `review: "compact/v2"` check reply names the package it is about in
`package` and `version`. When the request's `accepts` lists `picks.packages`, a
section about several plugins has `packages` instead: 2–16 `{package, version}`
objects sorted by `package`, each name once, and each a plugin that this check
covers at that version. No plugin may be in more than one `kind: "alfonso"`
section. The review passes these members unchanged in `picks.sections[]`, and the
review digest covers them, but `picks_digest` leaves out `package`, `version` and
`packages`. A reply that breaks these rules, or that sends `packages` when the
request didn't list it, is refused `consumer_contract_violation`. So is any of the
three in a check for a consent card.

A section may also carry a `grant` if the request's `accepts` lists `picks.grant`;
see [Signed permissions](#signed-permissions-in-a-review).

Entorhinal stores the picks unchanged with the checked plan and the pending card
target. The outgoing `consent.request` params add `card_picks`, `picks_digest`
(the lowercase SHA-256 of their RFC 8785 canonical JSON), and `require_presence: true`.
These fields are sent only if Cingulate declares `consent-card-picks/v1`; otherwise
the install refuses `consent_picks_unsupported` without filing a card. Neither a
publisher grant nor a previous install supplies the picks or the person's check.

Decline needs no picks or Verify it's you. To authorize an install, the recorded
approval must carry `presence: "verified"`, the matching card digest, and a
`selections` object with every section key, even when a section has zero picks.
Each value is an array of distinct offered IDs with a count between that
section's `min` and `max`. Entorhinal refuses an invalid settlement without
installing and reports `presence_required`, `card_changed`, or `pick_invalid`
with `detail.section` on the plan. The picks and their labels are not included
in the Fonso's plan preview.

`reserved:basal` and `reserved:prefrontal` can read any local install card or
review using `catalog.card_status`. Any other reserved module sees `unknown`
unless its own facts or picks are in the saved proof. On a verified, approved
card, only the module whose check supplied the picks can see
`selections: {<module id>: {<section key>: [id]}}`; Basal still sees the existing
`facts` without selections on pack cards. See the [served samples](../test-vectors/catalog-card-picks-v1/).
Only that same consumer sees the stored `picks_digest`, which is returned in every state of a card with picks.
Direct and other non-reserved callers still receive `caller_forbidden`.
An app or computer install review id can be used in place of a card id. Its proof stays `pending`
until the approved install commits, or `expired` after ten minutes if it was
never approved. A replaced review is never approved. The same facts and picks
visibility rules apply to both kinds of proof.

### Local capability declarations

`LocalCapabilities` supplies the resolver's local `cap/<area>[.<verb>]@<major>`
tokens and remains injectable for tests. The production source reads the daemon
catalog and unions the declarations of **ready** modules. Names beginning `cap-`
pass through the pure crate's `manifest_to_capability` adapter: `cap-code-read/v1`
becomes `cap/code.read@1`, and `cap-shell/v1` becomes `cap/shell@1`. Malformed names
are ignored and logged once per distinct name, never accepted as tokens. Missing
capabilities still fail the resolver's normal eligibility path, naming the package
and token. No new consumer operation or ad hoc spelling conversion is introduced.

### Computer install generations and acknowledgement

`catalog.agent_generation` and the agent-scoped form of
`catalog.ack_activation` (`{agent_id, generation_id}`, or `"target": "agent"`)
are retired. Both refuse with `operation_retired`. Generation reads use
`catalog.install_generation {}`, and acknowledgement uses
`catalog.ack_activation {target: "install", generation}`.

`catalog.install_generation` is open to reserved catalog consumers. It returns
`{active, ready}` filtered to the caller's declared consumer kinds. A generation
is one installed set of the computer's pinned packages, where a pin fixes a
package's exact version and digests. `ready` generations wait for every
required consumer to acknowledge them; `active` is the set in use, and
`degraded` is an active set that hit an error such as a revoked pin. Root
entries carry `installed_by` and, when there is a card, `card_id`; dependency
entries carry `dependency_of`. An approved computer review adds its `review_id`
as the generation's `card_id`.

Each `active` or `ready` generation can include `consumers`, the sorted list of
module IDs that had to acknowledge it. The list includes modules that already
acknowledged and modules that only needed to remove old packages. It is not
filtered to the caller's kinds. `[]` means no acknowledgements were required;
if the field is absent, the generation was built by an older version and the
required consumer set is unknown.

A package entry has a `connect_ref` only when the approved install review offered
a connection for the package's consumer. The value is the same 32-character
lowercase hexadecimal reference shown on the app's Connect row. The reference
is shared, so the same package version receives it on every computer that
reconciles the approved selection. A subsequent review that installs the same
version with connection needs replaces the old reference. Each Fonso still
needs its own approval to use the service key. See the
[connection samples](../test-vectors/catalog-install-target-v1/connect-ref.json),
captured by `catalog_install_target_connect_ref_round_trip`.

Acknowledgement is idempotent and refuses a generation that is not ready or
whose held status blocks activation. Both operations use local state only.

`catalog.installed {}` lists the fleet lock (`pinned: true`) and packages still
applied by this computer's active generation, including a degraded generation.
During an update, the old row stays `active` and unpinned until the replacement
activates; during a removal, the unpinned row stays without a replacement row.
`active` requires the exact version and archive (content hash for a GitHub
skill). If the lock and active generation have different archives for the same
name, version and kind, the row shows the locked archive. `used_by` describes
use of the package name regardless of version; it does not establish readiness.

`selected: true` identifies a root the fleet chose explicitly, even if another
root requires it. `required_by` lists the package's direct parents in the
selected dependency graph, sorted by package name. Parents are reported only
from a local generation matching the current selection exactly; if no matching
graph is held, `required_by` is absent. A pinned row with neither field is a
dependency whose graph is not known here yet. Rows that are no longer pinned,
including old active versions, carry neither field.

A catalog row of any kind includes `title` only if this computer holds the
verified manifest for that exact row and the manifest declares a title. The
local app and paired phone both use that local copy, not a registry listing or
the manifest of a different version.

A `memory-profile` row includes `memory_profile: {role, serves, default_for,
summary?}` only if this computer holds the verified manifest for that exact
row. `role` is `project`, `agent` or `base`. `serves` and `default_for` list
the domains declared in their respective manifest fields, in manifest order
(`[]` if none). `summary` is the manifest's summary, when present. Missing or
unverifiable manifests leave the entire member absent, meaning unknown. The
local app and paired phone responses use the same local manifest bytes, never
the online listing. To offer a pack for a project kind, use a `project` pack
whose `serves` includes that kind.

A package in the ready generation is `waiting` until activation, with
`waiting_for` listing its generation's remaining consumers in module ID order.
Without a matching ready row, a pinned package is `waiting` with `waiting_for: []`
when there is an active, degraded or ready local generation (the replacement
has not been prepared), or when a matching local generation is installed or
approved but not yet ready. A pin with no local generation evidence, or whose
source failed local verification, is `unknown` unless that exact archive is
already active. A package recorded as skipped for this computer is `skipped`;
a persona and its bundled flow can therefore report different readiness.

`approval_here: "needed"` flags a selected catalog release that is not
root-certified and whose exact name, version, manifest and archive have not
been approved on this computer. It is absent otherwise and does not change
`here`. An approval of an older version does not cover a selected update.

An installed catalog package, including a dependency, can have
`update: {version, approval_here?}`. The hourly poll checks its registry. The
read uses the verified local candidates and the current lock. It reports the
newest compatible release that is not withdrawn or revoked. An offer for a
dependency satisfies every current dependent's range and keeps every selected
root exact; other dependencies move only as they would in an update review.
A prerelease is eligible only when the installed version is itself a prerelease
with the same major, minor and patch. The nested `approval_here: "needed"` means the offered release
is not certified by the CortexKit root and its exact version and digests have
not been approved on this computer. The old release's approval does not count.
The offer itself does not replace the update review. See the
[compatible patch and excluded major](../test-vectors/catalog-installed-v1/dependency-updates.json) samples.

### Automatic package updates

`catalog.installed` reports the shared `auto_updates` switch. Before it is set,
a caught-up computer reports `{on: false, log_position: 0}`. After it is set,
the result includes `changed_at_ms` (Unix milliseconds) and `changed_on` (the
32-hex machine ID of the writer). A computer that can't read a current switch
omits `auto_updates`; it never installs automatically. A shared registry also
reports `fleet`, the first entry ID of its identity log, even when the switch
hasn't been set. It's stable across hub moves but changes when this computer
joins a different fleet. Compare positions only within the same fleet. A
standalone store omits `fleet`. The first write uses `expect_log_position: 0`.

`catalog.auto_updates_set {on, expect_log_position, expect_fleet?, request_key}` always
prompts on the asking device, for On and Off, at every safety level. It uses
the same routes as `catalog.review_apply`, but it doesn't name an install
operation the daemon can approve without Verify it's you. The reply is the new switch value.
Send `expect_fleet` with the fleet from the read, or omit it on a standalone
store. If the fleet or position doesn't match, `setting_changed` carries the
current value in `detail`. Both are checked again after the prompt, inside the
write. A retry of a saved request replays its reply without Verify it's you;
changing `on`, `expect_log_position`, or `expect_fleet` under the same key
refuses `request_key_conflict`. A computer that isn't caught up refuses
`hub_not_ready` before prompting. Local and remote switch changes wake
`catalog.installed_watch`. Turning On also requires every fleet member to
advertise automatic-updates support; otherwise it refuses `peer_build_too_old`.

The hourly and manual update checks classify offers against the same v2
review the apps show. An offer has `automatic: true` or `manual_reason`:
`major`, `too_new` (with `automatic_after_ms`), `publisher`, `asks`, `picks`,
`needs`, `removes`, `tried`, or `review_incomplete`. If neither field is present,
the offer hasn't been classified against the current lock. An unknown reason
means the update needs a person. Reads never contact consumers.

Automatic updates stay on the same major version, wait 24 hours after
publication, and require a complete review with no picks or removals. A
connection need waits for a person unless it belongs unambiguously to a plugin
update that keeps its installed sign-in: the fact includes an `update` object,
has no `sign_in` row in `update.rows`, and `update.added_scopes` is absent or
an empty list. Removing scopes alone does not block the update. Flow needs and
needs that cannot be tied to a qualifying plugin fact still require a person.
Each added or changed release must be root-certified by CortexKit
or already approved here; a new dependency from an outside publisher waits
for a person. Each consumer checking an outside release must also report
`asks: false` on that release's `catalog_consumer.check` fact. Absent or `true`
means it asks. The flag is not included in reviews or their digests.
CortexKit's own releases do not need this flag.

A text-only `card_section` reply carries the same decision in optional
top-level `package_asks: [{package, version, asks}]`. Each entry names an
added or updated non-present package from that consumer's check, with the new
version. Only `asks: false` says there are no new asks; `asks: true` or an
omitted package entry means it asks. `package_asks` must be an array of objects
whose `package` and `version` are strings and whose `asks` is boolean. An
unrequested or present package, a duplicate `(package, version)`, or a
malformed entry refuses the check with `consumer_contract_violation` and
`detail.field: "package_asks"`. The member is valid only on the text-content
path, not with `facts` or `flows`. Like per-row `asks`, it is removed before
anything enters the stored review or its digest, so otherwise identical
replies have byte-identical review bodies, sections and digests.

When On, the computer can apply an eligible update without Verify it's you. Off
wins if it lands before the install. A locally known revocation prevents a
shared install up to the point when the request is sent. A revocation learned
while the append is in flight can still leave the release selected, but the
activation checks prevent a blocked release from running. Each release in
its current automatic install carries `updated_automatically {version, at_ms,
computer}` from the shared audit, even on a computer that still needs local
approval. The audit records
the previous version (if installed), new version, review digest, computer, and
time in the same journal write as the install. A final activation
refusal or a person's removal or rollback marks the affected release tried,
as well as the original offer if an automatic install brought that release in.
A later check won't automatically retry a tried version. A rollback made
while some computer still ran an older build isn't remembered. If the switch
is turned on later, automatic updates may offer that version again.
See the [served samples](../test-vectors/catalog-auto-updates-v1/).

The top-level `updates: {checked_at_ms, complete, failed?}` describes the latest
finished check on this computer and is absent before the first check finishes.
`complete: true` means every installed catalog package's listing and its needed
dependency listings were read and verified within the search bounds. Otherwise,
`failed` lists `{registry, reason}` entries: `unreachable` for a network or HTTP
status failure, `invalid` for an unverifiable or malformed reply, or `bounded`
when the 64-package or four-version limit cuts the search short. `registry` is
always a URL. An unmapped scope without a default registry instead reports
`{scope, reason: "not_mapped"}`. Packages affected by a failure have no offer;
verified offers for other packages remain. Apps may
show "Up to date" only when `complete` is true and the row has no `update`.
A catalog package added after the last check makes `complete` false without a new
failure entry. The poll worker checks newly added packages after the same ten-minute
floor. The inventory read never contacts the registry.

`catalog.check_updates {}` starts the same update discovery as the hourly poll,
without checking installed release statuses or default packages. It returns
immediately with `{state: "started"}`, `{state: "running", started_at_ms}` if a
check is in progress, or `{state: "recent", checked_at_ms}` if one finished less
than ten minutes ago. The hourly poll and all callers share that floor. Local
Direct routes, including the trusted local Desktop, and paired Desktop and phone
routes without a Fonso or flow claim can ask for a check without confirmation.

Desktop and phone clients can open `catalog.installed_watch {}` without bus
credentials. Read `catalog.installed` on the initial cursor and on each later
notice, including when a release stops needing approval here, the selection
graph becomes known, an update check finishes, or the automatic switch changes.
The stream carries invalidations, not rows. For modules using the bus,
the `catalog.install` counter in `entorhinal.changes` also advances when a
consumer acknowledges a ready generation without being the last to do so.
See the [served inventory samples](../test-vectors/catalog-installed-v1/).

Generations use one serializer. A root installed through the computer flow
reports `installed_by: "person"`; an agent-proposed install reports
`installed_by: "agent_request"`. An approved computer review adds its `review_id`
as the generation's `card_id`. Each
closure entry adds `publisher: {fingerprint, scope, first_party}` while retaining
`publisher_fingerprint`. `scope` is the installed package scope (for example,
`@cortexkit`); `first_party` is the root-certificate result recorded for that local
generation at install time. Publisher grants never make a package first-party.
The fact is machine-local: shared pins do not carry it, and a machine receiving a move
must certify CortexKit keys against its own root. The generation optionally includes
`pinned_status: [{name, version, state, reason}]`, listing only closure versions
whose held status is not `available` or whose fast-lane confirmation is stale.
Stale entries add `stale_since_ms` without changing the last verified `state`.
The field is **absent**, not an empty list, when there is no status news. Pin identities and digests do not change.

For a **withdrawn** pin, the read shows the same `active` (or `ready`) generation, its
nonblocking `pinned_status` notice, and no new error. Existing pins remain usable;
withdrawal does not degrade a generation or block acknowledgement. For an applicable
**revoked** pin, the active generation becomes `degraded`, with
`error: {code: "pinned_revoked", name, version, reason}` and the revoked pin in
`pinned_status`. Tombstones have the same blocking effect with `pinned_tombstoned`.
A ready generation
remains ready but cannot be activated: acknowledgement refuses `activation_blocked`
with `detail: {name, version, reason}`. Even a retry of an old successful ack cannot
replay past newly learned blocking status. Prepare fails with `version_revoked` or
and consumer generation reads never need HTTP.

The revocation test uses only registry-attested `published_at`: at or after
`compromise_from` is blocked, strictly earlier remains usable, and an unknown
publication time is blocked. A tombstone is unconditional. Status ingestion and
its effects on active skill and flow generations commit in the **same SQLite transaction**,
whether the status came from a background feed or version verification during
prepare. Failed effects roll back status, feed cursor and ETag together. Health
and core generation reads never need HTTP.

Byte-exact install examples are in
[`test-vectors/catalog-install-target-v1`](../test-vectors/catalog-install-target-v1/README.md).
Its `status.json` covers withdrawn and revoked pins, the degraded generation, and
the blocked acknowledgement.

### Background status polling

After module startup opens its local store, one background task polls each distinct
scope in the shared local pin set, including with a default registry mapping. Each
poll refreshes registry keys and reuses the status-feed verifier, held ETag and
`?after=` cursor. Existing full-feed recovery rules handle history older than 30
days or feed rollback. A 304 changes no held status, cursor, ETag or generation.
Sequence, immutable package identity, and allowed transitions are checked per
version. A reply authenticates the saved statuses it touches, plus the saved
ones used to decide whether installed packages can still run. A clean reply
refreshes the local confirmation times of the other held versions without
loading their signed documents.
Prepare retains its existing immediate refresh for requested and pinned scopes;
it does not enqueue a duplicate background pass.

The hourly pass also fetches `/v1/registry/defaults` from the registry explicitly
mapped to `@cortexkit`, even before any packages are pinned. The list is a
`ck-catalog-defaults/v2` statement signed by a pinned `root_id`, never by an
online key. It uses a separate ETag and stores the latest verified statement
locally. Lower sequences or a
different statement at the held sequence refuse `feed_rollback`. Duplicate
statements, 304s, and `404 defaults_unset` replies leave the stored statement
unchanged. A signed newer statement with an empty mapping clears the defaults.
Registry removal refuses with `registry_has_status` if a defaults statement is
held, just as it does for accepted status history.

### Public catalog discovery cache (`catalog.available`)

Entorhinal keeps one computer-wide cache of the unsigned public Catalog index
(`GET <registry>/v1/browse?limit=50`, following `&cursor=...`) in three
machine-local, non-journaled SQLite tables (`catalog_browse_state`,
`catalog_browse_page`, `catalog_browse_package`, migration V75). Like
`catalog_defaults`, they are excluded from shared entries and cleared by
`store.adopt`; stores from another machine skip the background poller.

The `@cortexkit` registry is resolved through the configured scope mapping
(`catalog_registry_for_scope("@cortexkit")`). When that scope is unmapped or
removed, refresh passes skip gracefully without HTTP or writes. A background
poller separate from `catalog_poll` starts on `on_hello_ack` and polls once
shortly after startup and then once per hour. Each page is cached with its
cursor and strong `ETag` and refreshed with `If-None-Match`; a `304` reuses the
stored page JSON (and its next cursor) only when its cursor matches the page's
position. Refreshes refuse unknown `schema` (`ck-catalog-browse/v1` expected),
malformed JSON, empty or duplicate cursors, and pagination past 64 pages. After the final page, all three tables are replaced in **one SQLite
transaction** (never merged) and stamped with `read_at_ms`. Any page failure
keeps the previous cached copy untouched and waits until the next hourly tick
(no quick retries). Upstream rows carry `latest_version` (stored and served as
`version`), and `publisher` is derived as the `@scope` prefix of `name` before
`/`.

`catalog.available` (`reserved:prefrontal` and `Direct` unscoped routes only,
others and flow-scoped routes get `caller_forbidden`) reads only from the
read-only SQLite connection and answers immediately:

- Before the first snapshot: `{"ready": false, "packages": []}`.
- Once cached: `{ready: true, revision, read_at_ms, packages, next?}`. Each
  package row is `{name, version, kind, title?, summary, publisher, first_party,
  installed}`, sorted by `name`.
  - Only root-installable `first_party == 1 AND publisher == "@cortexkit"` rows
    are admitted (first-party discovery only; `role` packages are excluded);
    `memory-profile` rows are admitted only when `memory_role == "project"`
    (base, agent, and missing roles are always excluded), and `ability` rows
    only when `platforms_json` (when present as a JSON array of strings)
    contains this computer's platform (`std::env::consts::OS`, as in install).
  - `kinds` (optional non-empty array of `skill`, `flow`, `persona`,
    `memory-profile`, `plugin`, `ability`), `after` (optional non-empty
    exclusive `name` cursor), and `limit` (`1..=200`, default `100`) filter and
    page the result with `LIMIT limit + 1`. Unknown fields or invalid values
    refuse `invalid_request`.
  - `title` is omitted when absent (`skip_serializing_if`), so callers fall back
    to `name`. `installed` is computed live from `catalog_install_pin` by
    package `name`. `next` is the last returned package's `name` when another
    row follows, omitted otherwise.
  - `revision` is a 64-hex SHA-256 over the stored `content_digest` (SHA-256
    over all cached package rows' `name`, `kind`, `version`, `title`, `summary`,
    `publisher`, `first_party`, `memory_role`, and `platforms_json` in `name`
    order) plus `"\n"` and the sorted `(name, version)` pairs of
    `catalog_install_pin`. It changes when cached package content or install
    pins change, and stays identical across an unchanged `304` refresh and
    across pages read from one unchanged snapshot.

If `!ready` or `now_ms - read_at_ms >= 3_600_000`, `catalog.available` also
kicks a non-blocking background refresh without waiting for it: only one
refresh pass (hourly or on-demand) runs at a time, and on-demand triggers have
a 60-second in-process cooldown after an attempt so offline callers never
storm the registry.

**Security boundary.** `/v1/browse` is unsigned and `title`/`summary` are
publisher-written text for quoted presentation by `knowhow`. Neither these
tables nor `query_catalog_available` are ever read by `catalog_prepare`,
`catalog_install`, `catalog.review_prepare`, `catalog_trust`, or any signature,
trust, or permission path. Installing still resolves and verifies signed
manifests, publisher certificates, and status feeds from scratch.

Byte-pinned served examples live in
[`test-vectors/catalog-available-v1`](../test-vectors/catalog-available-v1/README.md).

### Signed default installs for new fleets

The same signed statement can carry an `install` array of up to 16 unique
`@cortexkit` package names with exact catalog versions. The list is covered by the
root signature. Invalid entries refuse the statement as `statement_invalid`.
Each major, minor and patch component is at most 2^53 − 1, as in other catalog
versions.
Only a fleet whose registry was created from scratch by this build is eligible.
Migration 59 records the fleet marker at creation, not when upgrading a registry;
if first creation is interrupted before migration 59, the fleet stays unmarked
and the person can install the starters through a normal review. Joining a hub
uses the hub's marker (or its absence), not the joining computer's local marker.

An eligible fleet adds a listed package at its exact version only if that name
is absent from the install set. The normal signature, dependency and consumer
checks still run. The publisher and any new dependencies must be CortexKit
root-certified; packages that require choices or connections still need a review.
An automatic add does not prompt the person to approve the install. The list
does not grant any permissions for using the installed package. An installed
name is left at its current version. `ck packages status --computer --json` shows
refusals under `default_install_errors` with the name, version and error code.
See the [served examples](../test-vectors/catalog-default-install-v1/).

The normal install-set write records a successful automatic add in the same
transaction. The hub's ordered log settles simultaneous adds. On marked fleets,
every removal of an `@cortexkit` root is also recorded, including an ordinarily
installed root that was never in a defaults list. A later defaults list does not
re-add a recorded name; a person can still explicitly install it again.

Before a hub write or bootstrap snapshot can publish the marker or install
history, every verified live peer must advertise `catalog.install.defaults` in
its signed `shared_ops`, in addition to the capabilities required by the ordinary
install write. Publish the list only after every computer has an Entorhinal
reader for the list and a Prefrontal reader that can load the starter personas.
A returning or joining older build must upgrade before it can read a log that
already contains either table or an install write carrying default-install history.

The hourly phase is a random millisecond offset in `[0, 3600000)`, saved once in
machine-local `catalog_poll_clock` storage, not the shared identity journal. Startup
polls immediately; subsequent successful passes align to that wall-clock phase.
One failed pass is retried after one minute; the wait doubles with each further
failure, capped at six hours, measured by Tokio's
monotonic timer. A successful pass resets failures and returns to the next hourly
phase. Scopes are rediscovered each pass; one scope's failure does not skip others.
The poller holds only a weak store slot, and opens transient store handles solely
for synchronous database work, never across an HTTP await.

Health reads only atomic gauges: `catalogLastSuccessMs` (null before a successful
pass), `catalogLastError` (null or a named code), `catalogConsecutiveFailures`
(failed passes since the last successful pass), and `catalogScopesPolled`
(cumulative scope attempts). With neither pinned scopes nor an explicit defaults
registry, the pass succeeds without a network request.
The last error is cleared on success. These gauges do not independently change the
module's health status and do not include the foreground prepare refresh.

Implementation decisions where the CortexKit catalog contract v1 leaves details
open: one schedule and
backoff apply to a whole pass; the first
retry is one minute; success realigns to the hourly phase rather than retaining retry
drift; the first blocked pin in closure order supplies a generation's single error
while `pinned_status` lists all status news; an already degraded generation updates
its blocking reason on subsequent status news. The local scheduling table is
created lazily for stores predating polling. The offset belongs to this local store
and is never replicated to other machines through the shared identity journal.

Flows pinned by any live Fonso whose verified manifest requires at least one
capability also use a ten-minute lane. Its failure retries are one minute,
doubling to a ten-minute cap, independent of the hourly lane's backoff. The lane
also polls on the next minute tick once its delay has passed by wall time, which
happens after sleep, or when the wall clock was set back. Minute
ticks discover pins from the content store (without refetching manifests). An
independent freshness timer wakes at the earliest persisted fifteen-minute
deadline, including while a registry HTTP request is pending. Post-commit
invalidations recompute that deadline after confirmation and lane changes.

Migration 20 adds machine-local `catalog_status_confirmation` and
`catalog_fast_lane` tables outside the journal. Signed `changed_at` describes a
registry event, not a confirmation, so it cannot serve as this clock. Every
successful registry status read, including duplicates and complete feed 304s,
records a confirmation transactionally. Lane entry and confirmations survive a
restart; migration 19 is unchanged. Install records lane entry in its pin
transaction; other incoming live pins are discovered on the next minute tick.
A pin becomes stale 900,000 ms after its last confirmation in the lane (or entry
if never confirmed there). `stale_since_ms` is that deadline, and clears on a
successful confirmation. After the clock was set back, a confirmation dated more
than a minute in the future makes the pin stale at once, with the current time as
`stale_since_ms`, and a lane entry dated that far ahead starts its grace period
again. `stale_since_ms` appears on generation `pinned_status` notices and
on `context.session`'s flow-pin `status` object. Skills and capability-free flows
never receive it. Staleness does not degrade generations or block activation:
core holds execution until status is fresh again. Fresh replies retain their
existing bytes.

### Integration decisions

`catalog.status_watch {token?}` is open to every principal and uses the same held
watch transport, watch caps (16 per caller route, 64 per machine), cancellation
and drain lifecycle as the identity watches. Notices are either `{kind:"resync", token}` or
`{kind:"changes", token, generation, changes:[{name, version}]}`. Tokens combine
the process incarnation and a local status generation; malformed, foreign,
future or expired tokens resync. A notice exceeding 192 KiB becomes a resync.
The poller publishes committed status snapshots after each scope attempt and
each freshness deadline, with no store lock held during emission. Only state,
blocking judgement and stale marker changes invalidate consumers; an ordinary
confirmation advance while fresh is silent. A resync asks the consumer to read
its generation or context statuses again. Byte-exact automation-pack examples
are in [`test-vectors/catalog-packs-v1`](../test-vectors/catalog-packs-v1/README.md).

Agent-tool preparation targets only the calling Fonso. Check and prefetch share
one consumer interface, human sections use existing Cingulate fields,
and activation uses the existing reserved-core admission identity. Existing
resolver rules remain authoritative: re-resolved subjects choose the highest
eligible version, unrelated pins remain fixed, replacing a root replaces its range,
and status changes stale a ready plan. Hire uses its own preparation path.

## Multi-root resolver adapter

A Fonso can have several root packages (packages it installed directly), but
its roots may contain at most one package of kind `memory-profile` and at most
one of kind `persona`. Dependencies of those kinds do not occupy a root slot, and
upgrading the same root package to another version keeps its slot. Preparation
checks the resolved roots before checking whether the closure can be installed.
Installation rechecks the proposed roots against the live pin set in its transaction.
A conflict is refused as `kind_slot_taken` with the kind, held root and requested
root; a profile or persona swap is not available yet because there is no
user-facing remove-root operation.

The resolver takes one root. The roots are combined under one synthetic root
whose requirements are a range per package: roots being installed or upgraded
keep their requested range, while every other root, and every pinned package it
reaches through its dependencies, is held at its exact pinned version. The pure
crate's `synthetic_root_ranges(registry, roots, subject_roots, current_pins)`
constructs the root requirements from the pinned versions' own dependency graph. Core
passes root metadata and held-status-overlaid candidates to the pure `resolve_roots`
entry point; there is no second range builder or conflict mapper. Callers supply
locally verified record/manifest candidates (including the manifests of current
pins); core overlays held `catalog_status` eligibility and the caller's local
capability tokens. Unheld versions are not candidates. No network or content-store I/O runs under the store
read snapshot.

- Install makes the named spec the subject root. Non-subject roots and their
  pinned dependencies get exact `=<version>` synthetic-root ranges.
- A named upgrade makes that root and its dependencies not reachable from any
  other root the subject. Its requested range replaces its old range. Packages
  outside that set remain exact pins.
- Upgrade-all uses every root's recorded range, releasing all dependencies.

Subject dependencies are computed from current pinned manifests, not from newer
candidates. Subject dependency packages are not synthetic roots, so a dependency
is removed when no remaining root needs it. The synthetic root is stripped from
closure and moves. The pure resolver computes up/down/same/added/removed against
all current pins. An exact-pin range conflict becomes `pin_conflict`, identifying
the package, `pinned_version`, requesting package and incompatible range from the
resolver refusal; other resolver refusals retain their codes. Install never moves
an unrelated pin, and a named upgrade cannot move a shared dependency.
