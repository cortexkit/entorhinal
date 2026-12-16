# App command review vectors

These are shared contract examples for publisher and installer readers. They do
not enable commands, publish packages, or change the `ck.json` format. No
case is a publishable archive: the examples contain no Wasm or real package
contents, and nothing launches Mail or sends email.

## Which reader checks each case

The publisher and installer check the command declaration, including duplicate
JSON members, and [compare the two manifests](#catalog-joins-and-publisher-wire-mapping)
for matching platforms, action counts, name and version. The installer also
checks the entire manifest grammar. These seven manifest cases test only
the installer's diagnostics:

- Raw number rules: `invalid-manifest-known-number-range`,
  `invalid-manifest-known-number-spelling`, `invalid-manifest-private-number-range`
  and `invalid-manifest-private-number-spelling`.
- Schema rules: `invalid-manifest-schema-misplaced-keyword`,
  `invalid-manifest-schema-private-keyword` and `invalid-manifest-schema-private-type`.

For example, both readers reject a duplicate key inside a schema. Only the
installer has to identify a misplaced schema keyword. The publisher may still
refuse a malformed command in an installer-only case, but need not report the
installer's exact reason. Publication never replaces installation checks.

All nine `draft` cases exercise the host's command decoder, not a package
reader. Neither publishing nor installing an ability requires a draft.

## Manifest review

Pass the original `ability.json` bytes to review; do not reserialize them.
Review uses installed `ck-ability/1` rules, including the 64 KiB limit, raw
JSON scan, and unchanged depth and schema limits. It takes no Wasm and
returns no invocable package. In particular, root `namespace` is unknown, and
built-in and reserved names are refused.

The only extension is the optional `reach.app_commands` member. When present
it must be exactly one entry of this shape:

```json
[{"platform":"macos","app":"com.apple.mail","command":"create_draft","operation":"<op>","outside":true}]
```

All five members are required and non-null. `platform`, `app`, `command`, and
`operation` are strings; `outside` is a boolean. The host registry fixes the
case-sensitive platform, app, command, and outside effect. The sole operation
must be acting (`acts: true`) and `<op>` must equal its name. Any valid operation
name can be bound; `create` is not special. Operation `input` and `output` are
ordinary package schemas, not host argument schemas, and cannot select a decoder.

`reach.apps`, `reach.sites`, and `reach.stores` are still required and must all
be empty with this extension. The manifest's `platforms` must be `["macos"]`.
The valid command satisfies the reach-nonempty rule in review only. If the
member is absent, ordinary reach rules apply, including `/reach` `reach_empty`
when all three arrays are empty. The canonical reach digest includes the
whole reach object, including the command and its binding when present.
Ordinary manifests return no commands and the same digest as the loader.

All current loaders refuse the `valid-*` **command manifests** with
`/reach/app_commands` `member_unknown`: `load_bytes`, `load_dir`, built-in
parsing, and the archive reader (which delegates to `load_bytes` before its
join comparisons). An accepted review is neither an install nor permission
to run a command.

### Refusal pairs and order

| Check that fails | Field | Reason |
| --- | --- | --- |
| `app_commands` is not an array, including null | `/reach/app_commands` | `wrong_type` |
| Entry count is not exactly one | `/reach/app_commands` | `count_out_of_range` |
| Entry is not an object | `/reach/app_commands/0` | `wrong_type` |
| Entry has an unknown member | `/reach/app_commands/0` | `member_unknown` |
| Entry is missing a required member | `/reach/app_commands/0` | `member_missing` |
| Known entry member has the wrong type | `/reach/app_commands/0/<member>` | `wrong_type` |
| Entry `platform`, `app`, `command`, or `outside` differs from the registry | `/reach/app_commands/0/<member>` | `value_unknown` |
| `apps`, `sites`, or `stores` is nonempty alongside commands | `/reach` | `reach_mixed` |
| Operation count is not one | `/operations` | `count_out_of_range` |
| Entry `operation` does not match the sole operation's name | `/reach/app_commands/0/operation` | `value_unknown` |
| The sole operation has `acts: false` | `/operations/0/acts` | `command_not_acting` |
| Manifest `platforms` count is not one | `/platforms` | `count_out_of_range` |
| The sole manifest platform is not `macos` | `/platforms/0` | `value_unknown` |
| Installed-style name check rejects a built-in or reserved name | `/name` | `builtin_name` |

`reach_mixed` and `command_not_acting` are the only review-only `PackageReason`
additions. Other reasons and validation rules come from
[package-v1](../package-v1/README.md), with the review pointer rule below.

1. Apply the raw size limit and scan, then the existing generic checks in their
   usual order: format, name, version, title, operations, reach, platforms.
   A generic failure retains its generic pair subject to pointer redaction;
   for example, duplicate operation names or platforms do not become binding
   or platform-count errors.
2. Within reach, after `apps`, `sites`, and `stores` pass, check `app_commands`
   in table order: array type, count, entry object, unknown members, missing
   members, member types, then registry values. Check types in order `platform`,
   `app`, `command`, `operation`, `outside`, and values in order `platform`,
   `app`, `command`, `outside`. Check `reach_mixed` next. Apply `reach_empty`
   only when `app_commands` is absent.
3. After the generic platforms check, check operation count, binding,
   `command_not_acting`, platform count, and the `macos` requirement, in that
   order. Check built-in and reserved names last.

### Review-only pointers

Review keeps the reason but walks the field path only through known members at
their grammar positions, stopping before the first unknown segment. The root
is the empty string `""`. Unknown keys, including `namespace` at the root,
never appear in the pointer, Display, or Debug. An index is kept only for a
real position under a known array; the object key `"0"` is never an index.

Unlike package-v1 loader pointers, `duplicate_member` points to the known
part of the repeated member's **parent** path, even if the repeated member
is known. Repeating `app_commands` gives `/reach`, while a second
`out\u0073ide` after `outside` gives `/reach/app_commands/0`. Other scan
reasons, such as `number_not_integer` and `number_out_of_range`, keep a known
final member such as `/reach/app_commands/0/outside`, but drop an unknown key.

At a schema node, all dialect keywords count as known, even if one is
misplaced for the node's type. For example, an object input with `minLength`
gives `/operations/0/input/minLength` `schema_keyword`. The walk stops at
`properties` rather than exposing any publisher-chosen property name, even
if that name happens to be a dialect keyword.

## Catalog joins and publisher wire mapping

The manifest cases pair raw `input.json` (`ability.json`) with complete synthetic
`ck.json` examples. The catalog root `name` and `version` match the manifest,
and the `files` entry for `ability.json` pins the SHA-256 and length of the raw
bytes. These are separate checks. Each join case has a complete catalog as its
`input.json`, referencing a valid manifest case and differing from its `ck.json`
only at the stated catalog value, if any. Counts come from the manifest's
operations (`acts: true` counts as acts, `acts: false` as reads); platforms come
from the manifest's `platforms`. The valid join has one act, no reads, and
`["macos"]`. The publisher reports the first mismatch in this order: platforms,
acts, reads, name, version. The installer checks name and version first.
Both reject any mismatch. These samples do not substitute for archive or catalog validation.

The publisher check's outer refusal is `manifest_invalid`, with detail exactly
`{document, field, reason}`:

| Failure | `document` | `field` | `reason` |
| --- | --- | --- | --- |
| Manifest review | `ability.json` | Redacted review pointer (`""` for the root) | Exact `PackageReason` spelling |
| Join platforms | `ability.json` | `/platforms` | `catalog_mismatch` |
| Join acts | `ck.json` | `/body/ability/actions/acts` | `catalog_mismatch` |
| Join reads | `ck.json` | `/body/ability/actions/reads` | `catalog_mismatch` |
| Join name | `ability.json` | `/name` | `catalog_mismatch` |
| Join version | `ability.json` | `/version` | `catalog_mismatch` |

`catalog_mismatch` is publisher-wire only, not a `PackageReason`. The catalog
platform mismatch changes `/body/ability/platforms` in `ck.json`, but the
reported pointer is `/platforms` in `ability.json`.

## Draft requests

The registry selects the typed decoder for `create_draft`; the package schema
does not. Pass the original raw request (at most 512 KiB) through the
unique-member JSON scan and decoder. The object has exactly `to`, `subject`,
and `body`, all required. `to` is an array of 1–50 strings. Each must be an
ASCII addr-spec of at most 254 bytes, with exactly one `@` and no display
names or header syntax. The local part is at most 64 bytes, split by dots into
nonempty components of ASCII alphanumerics, `_`, `+`, or `-`. The domain has
at least two dot-separated DNS labels of 1–63 ASCII alphanumeric or hyphen
bytes, without a leading or trailing hyphen. Duplicates are detected at the
later index by comparing the domain case-insensitively and the local part
case-sensitively.

`subject` must have 1–200 Unicode scalar values and `body` must have 1–65536
UTF-8 bytes. Both reject Unicode general categories Cc and Cf (Unicode 15.1
base set), including U+00AD, U+FEFF, and direction marks, embeddings,
overrides, and isolates. Both allow U+200C and U+200D. Only the body allows
LF, TAB, U+2028, and U+2029. A string made entirely of Unicode White_Space
and/or the two joiners is blank. The decoder preserves accepted decoded
strings and recipient order without trimming or normalization.

The closed `DraftReason` set and its fields are:

| Field | Reasons |
| --- | --- |
| `""` | `too_large`, `not_json`, `duplicate_member`, `wrong_type` (root is not an object), `member_unknown`, `member_missing` |
| `/to` | `wrong_type`, `count_out_of_range` |
| `/to/<index>` | `wrong_type`, `address_invalid`, `not_unique` |
| `/subject` or `/body` | `wrong_type`, `length_out_of_range`, `text_control`, `blank` |

The first failing check wins:

1. Raw byte limit, before scan or decode.
2. Unique-member scan and JSON decode. An escaped spelling of an existing
   key is a duplicate, not a second key.
3. Root object type, then unknown members, then missing members. Next check
   the type of `to`, each `to` entry in index order, `subject`, then `body`.
   All types are checked before any value checks, even recipient count.
4. Recipient count, then each address in index order (syntax before
   uniqueness for the current address). Check `subject` before `body`, and
   for each, length before controls before blank.

Errors do not include request text, addresses, or unknown keys. Draft reasons
are separate from manifest review and join reasons.

## Registry pin

`registry.json` is UTF-8 RFC 8785 canonical JSON with no final newline. Its three
root members are `version` (the integer `1`), `commands` (a one-entry array),
and `reserved_names` (the sorted list of the five existing built-in names and
the additional reserved package name). The command object has `platform`,
`app`, `command`, `outside`, and `label`. Its values are `macos`,
`com.apple.mail`, `create_draft`, `true`, and `Create a draft email in Mail`,
respectively. The label is fixed host metadata for these examples, not live
consent wording or text derived from a package title. There is no operation
name in the pin: binding names vary by manifest. Consumers can pin these bytes;
the host never reads the file as a registry.

## Case inventory

Every case directory contains `input.json` and `expected.json`. Manifest cases
also have `ck.json`. A successful manifest expectation contains `kind`,
`reach_digest`, and `commands` (each with `command` and `operation`, or an
empty array for an ordinary ability). Successful draft expectations are
exactly `{"kind":"draft","accepted":true}`. Manifest and draft refusals have
only `kind`, `field`, and `reason`. Join expectations have only `kind: "join"`,
`manifest` (the referenced manifest case), and `field` (`null` on success).
Each invalid case names its accepted control.

| case | kind | control |
| --- | --- | --- |
| valid-manifest-create | manifest | |
| valid-manifest-compose | manifest | |
| valid-manifest-ordinary | manifest | |
| invalid-manifest-acts-false | manifest | valid-manifest-create |
| invalid-manifest-duplicate-list | manifest | valid-manifest-create |
| invalid-manifest-escaped-outside | manifest | valid-manifest-create |
| invalid-manifest-extra-operation | manifest | valid-manifest-create |
| invalid-manifest-known-number-range | manifest | valid-manifest-create |
| invalid-manifest-known-number-spelling | manifest | valid-manifest-create |
| invalid-manifest-non-mac | manifest | valid-manifest-create |
| invalid-manifest-outside-false | manifest | valid-manifest-create |
| invalid-manifest-private-duplicate-object-index | manifest | valid-manifest-create |
| invalid-manifest-private-duplicate | manifest | valid-manifest-create |
| invalid-manifest-private-number-range | manifest | valid-manifest-create |
| invalid-manifest-private-number-spelling | manifest | valid-manifest-create |
| invalid-manifest-protected-name | manifest | valid-manifest-create |
| invalid-manifest-reach-mixed | manifest | valid-manifest-create |
| invalid-manifest-schema-misplaced-keyword | manifest | valid-manifest-create |
| invalid-manifest-schema-private-duplicate | manifest | valid-manifest-create |
| invalid-manifest-schema-private-keyword | manifest | valid-manifest-create |
| invalid-manifest-schema-private-type | manifest | valid-manifest-create |
| invalid-manifest-unknown-command-member | manifest | valid-manifest-create |
| invalid-manifest-unknown-root | manifest | valid-manifest-create |
| valid-join | join | |
| invalid-join-acts | join | valid-join |
| invalid-join-platform | join | valid-join |
| invalid-join-reads | join | valid-join |
| invalid-join-name | join | valid-join |
| invalid-join-version | join | valid-join |
| valid-draft | draft | |
| invalid-draft-address | draft | valid-draft |
| invalid-draft-body-control | draft | valid-draft |
| invalid-draft-duplicate-recipient | draft | valid-draft |
| invalid-draft-escaped-duplicate | draft | valid-draft |
| invalid-draft-recipient-type | draft | valid-draft |
| invalid-draft-subject-blank | draft | valid-draft |
| invalid-draft-subject-control | draft | valid-draft |
| invalid-draft-unknown-member | draft | valid-draft |
