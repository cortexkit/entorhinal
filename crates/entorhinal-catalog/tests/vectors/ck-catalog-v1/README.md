# CK catalog contract v1: reference test vectors

These vectors freeze the byte-level parts of the CK catalog contract v1: the
package-name to Basal-id mapping and scope claims, the signed `ck-record/v1`,
the strict ustar archive reader, the signed `ck-status/v1` and the status
feed, the signed key and status statements, the resolver, the signed
`ck-starter-bundle/v1` and the signed `ck-catalog-defaults/v2`. The CK registry
in `cortexkit-cloud` (CLOUD, the TypeScript producer) and Entorhinal (Rust) MUST
both reproduce these bytes and outcomes exactly, and each pins this directory
at a specific commit of the `prefrontal` repository.

After the install-target cutover, Prefrontal no longer answers per-agent
catalog CHECK requests or uses their single-head closure and flow or memory
pin rules. The persona v2, record, and resolver vectors remain published
evidence for the registry and Entorhinal. Prefrontal's runtime install target
reads use `catalog-install-target-v1`.

> **TEST-ONLY KEYS.** The Ed25519 seeds are public. Each locally generated
> seed is SHA-256 of a fixed sentence printed next to it. Anything signed by
> these keys proves nothing. No client, registry or trust store may ever
> accept them outside these vectors.
>
> Each role has its own keys, so no case passes because two roles share one:
> two TEST-ONLY registry roots, two TEST-ONLY online status keys, a separate
> TEST-ONLY `@cortexkit` publisher-certification root, two TEST-ONLY
> `@cortexkit` publish keys and three TEST-ONLY third-party publisher keys.
> `statements.json` → `keys` lists these keys; `record.json` and `status.json`
> list the ones they use.

## Files

| File | What it pins |
| --- | --- |
| `names.json` | The pure name-to-Basal-id function: valid names (short form, exactly 46 bytes, hashed form, two names sharing a 29-byte prefix, prefixes ending on a hyphen or on the separator, ASCII case folding, a 39-byte scope and a 64-byte package name at their limits), refused names with the part that failed (including boundary hyphens in `@a-/b` and `@a/-b` and the 40-byte scope and 65-byte name), the registry's binding check (`id_bound`, `name_not_canonical`), scope claims (`scope_reserved` for `cortexkit`, `ck`, `catalog`, `registry`), and first-publish `kind_prefix` checks. |
| `persona-v2.json` | Complete `ck.json` texts pin persona v2 body shape, capability tags, needs and deliveries, uniqueness, declared dependencies, and persona options. |
| `role.json` | Amendment 1: complete `ck.json` texts pin the `@cortexkit` publisher restriction, the role's single worker contract, tool tags, listed prompt, and empty package dependencies. |
| `plugin.json` | Amendment 2: complete `ck.json` texts pin the connector and capability pair, the derived tag, the connector publisher rule, auth shapes including the `api_key`-required `key_provider` (1-64 bytes of `a-z 0-9 _ - .`), action counts, listed files, and skill and flow dependencies. Amendment 8 adds a connector with `tools: "from_server"` and no action counts, and its refusals. |
| `github-skills.json` | GitHub skill references, persona v2 and plugin manifests, and folder listings with their content hashes and unsupported-source refusals. |
| `skill-package.json` | Amendment 19: complete `skill` packages and their `SKILL.md` files pin accepted publishes (script and reference members, the unprefixed-name exception, description and front-matter size limits), 36.2 publish refusals, the three `ck.json` refusals, and an accepted persona v2 manifest naming a catalog skill. |
| `ability-package.json` | Amendments 3 and 11: complete `ck.json` texts and guide bytes pin ability publishes, namespace and guide refusals, and the `ability` member of a browse entry. |
| `card-proof.json` | Amendment 2: unsigned method-result samples pin flow `card_facts` pass-through, the 16 KiB limit, and the five `catalog.card_status` answer shapes. |
| `card-picks.json` | The automation pack's install-card pick lists, approval and decline answers, refusals, approved status, and Basal's binding request. |
| `record.json` | JCS (RFC 8785) cases, three real packages (a skill with a script, a script flow and a module flow) as members, `ck.json` text and ustar archive bytes, their `ck-record/v1` records with canonical JCS text, SHA-256, the exact signing input and the Ed25519 signature, then verification cases with expected outcomes. Standalone body cases pin flow script/module exclusivity, memory-profile roles and `default_for`, and persona v2 roots and package references. |
| `archive.json` | The strict ustar reader: one valid skill archive with its SHA-256 and members, then one case per refusal (bad header checksum, wrong magic or version, base-256 size, missing terminator, non-zero bytes after the terminator, pax and GNU headers, links, directory entries, `..` and other bad paths, a path over 255 bytes, duplicates and case collisions, a truncated member, a missing `ck.json`, more than 1,000 members), each with its expected `archive_invalid` rule and offset; valid script-flow and module-flow archive cases; and the pure path rules (`path_invalid`, `path_too_long`, `path_not_ustar`). |
| `status.json` | Signed `ck-status/v1` records for a skill and a flow, with root-signed tombstones. Client apply cases cover signer roles, compromised online keys, sequence and terminal-state rules, and signature and domain checks. Includes status feed replies and poll outcomes, publisher compromise-time cases, and the per-kind effect table. |
| `statements.json` | `ck-registry-key/v2` (root-signed online key statements), `ck-key-rotation/v1` (both signatures), `ck-key-cert/v1` (publisher certification, with key-window cases) and `ck-status-request/v1` (withdraw and unwithdraw with `after_sequence`), each with valid and negative cases. |
| `resolver.json` | The semver dialect (range satisfaction, refused ranges and versions, precedence order), the capability token grammar `cap/<area>.<verb>@<major>`, and closure resolution cases with expected picks, pin moves and refusals, including memory-profile roles and agent slot occupancy. Every core part (major, minor, patch) is at most 2^53 - 1 everywhere a version appears (`version_core_above_safe_integer` refuses `9007199254740992.0.0`, `0.9007199254740992.0` and `0.0.9007199254740992`; `9007199254740991.0.0` is accepted). |
| `starter-bundle.json` | A strict bundle ustar containing a persona and skill, with a root-certified `@cortexkit` signer, signed record and status envelopes, expected hashes and signing input. `bundle.json` binds each exact record-member byte sequence with `record_member_sha256`; changed record bytes are refused as `record_mismatch`. The bundle certificate member is `bundle.cert.json`; unlisted members are refused as `archive_invalid` with rule `member_unlisted`. Also includes a standalone invalid persona-manifest case: a body with `memory_scope` is refused as `manifest_invalid`. |
| `unknown-member.json` | Generated here, not imported: `ck.json` manifests refused for unknown members, each naming its dotted path: a flow manifest carrying the record's `flow_version` at top level, an unknown flow body member, an unknown member in a `files` element, and the two inputs that still yield `json` (truncated bytes, and valid JSON whose top level is not an object). |
| `manifest.json` | Amendments 12 and 14: complete `ck.json` texts pin the optional top-level `title` on a persona and on a flow, refusals for a bad title, UTF-8 byte counting at 64 and 65 bytes, the `title` copied to the browse entry, and the optional top-level `forked_from` fork origin with its refusal fields. |
| `defaults/defaults-v2.json` | Locally generated `ck-catalog-defaults/v2` statements and HTTP replies, with the pinned test root, its online key statements, sequence and replay cases, the seq-2 `install` list with the four quick-session personas, and client refusals including bad `install` entries. |
| `defaults/existing-project-keeps-record.json` | Prefrontal's client-only case: a later eligible default does not change a pack the project has already recorded. |
| `defaults/display-text.json` | Root-signed v2 defaults: one accepted list where one kind carries both display fields and another carries neither, plus refusals for bad display fields. |
| `refusals/refusals.json` | CLOUD's byte-for-byte publish-refusal vectors: six 422 `manifest_invalid` replies with the full request and reply. |
| `refusals/refusals.test.ts` | Pins the six refusal field spellings and their 422 `manifest_invalid` replies. |
| `generate.ts` | The generator and reference implementations. |
| `generate.test.ts` | Checks the generated files, the pinned checksum of CLOUD's publish-refusal import, and root-set signing and application. |
| `defaults/reference.ts` and `defaults/reference.test.ts` | The v2 online-key reply reader and root-verified defaults client checks. |

## Automation packs update (2026-11-13)

The contract now permits a flow body with `manifest` and exactly one of
`script` or `module`. `@example/hello-module-flow` sits beside the original
script flow in `record.json`'s packages, signed records and verification
cases. It uses the same TEST-ONLY publisher key. Its archive contains
`flow.json` and `flow.wasm`; the latter is the fixed eight-byte WebAssembly
header/version sequence `00 61 73 6d 01 00 00 00`, never executed. Both flow
archives also appear as valid cases in `archive.json`. The original packages,
records and cases retain their bytes.

Following the existing standalone persona-body case, `flow_body_cases`
checks only the script/module choice: script and module bodies are valid;
`flow_body_both` and `flow_body_neither` refuse `manifest_invalid`, field
`body`. This is not a general manifest-schema validator and does not change
record verification. These additions let Entorhinal's strict catalog-package
parser pin both executable forms and their exclusivity rule.

No vector here carries `pinned_status` or a generation sample (the installed
package graph and its per-pin status from `catalog.agent_generation`, contract
section 10.3). The signed registry status records in `status.json` are a
different wire format, so they do not gain `stale_since_ms`. Entorhinal will
publish generation samples with an available-but-stale pin and a revoked pin
separately.

## Memory-pack roles update (2026-11-30)

Standalone `memory_profile_body_cases` in `record.json` cover the three
roles, the project-only `default_for` list and pass-through of keys owned by
Mnemonic Cortex. New closure cases in `resolver.json` cover a persona's
agent-only memory profile, the refusal of a base pack as a root, and the
refusal of a second pack in an agent's memory slot. Every pre-existing
vector retains its bytes.

## Registry root set

Each pinned root is `{root_id, public_key}`. A root ID starts with `root-`
and uses at most 64 bytes of lowercase ASCII letters, digits or hyphens.
The registry roots sign online key statements, tombstones and defaults;
online keys sign the other status states. All signatures in these cases use
Ed25519 in 128 lowercase hex digits.

`statements.json` → `ck-registry-key/v2` includes the `GET /v1/registry/keys`
reply (`ck-registry-keys/v2`, oldest statement first). Each case supplies its
pinned roots, held statements, canonical JCS, signing input and expected
outcome. The first failing check wins:

- `genesis` names the existing online key with its original `valid_from`.
  `later_online_key` adds its successor; `later_key_without_genesis` shows a
  successor needs no prior statement. `second_pinned_root` uses another root
  in the pinned set without a co-signature.
- `compromise_existing_key` marks an already held key compromised.
  `compromise_before_genesis` adds a key already compromised.
- `duplicate_json_member` and `unknown_field` refuse `statement_invalid`.
  `other_registry` refuses `record_mismatch`; `unpinned_root` refuses
  `key_unknown` even with a valid signature from that root.
- `bad_signature` and `bad_signature_on_replay` refuse `signature_invalid`.
  With a valid signature, `byte_identical_replay` and `reformatted_replay`
  are no-ops because their JCS bytes match the held statement.
- `held_id_other_key`, `held_key_other_id`, `reserved_root_id`,
  `pinned_root_public_key` and `different_compromise_time` refuse `key_conflict`.

`status.json` → `apply_cases` includes `root_signed_tombstone` (accepted),
`online_signed_tombstone` and `root_signed_available` (both `signer_not_allowed`).
In status verification the signer-role check comes after `key_unknown` and
before `signature_invalid`, as shown by `unknown_signer_before_role` and
`signer_role_before_signature`. After signature and pin matching, a record
already held is a no-op; an unheld record from a compromised online key
refuses `key_revoked` before sequence checks. The same backdated record
appears in `unheld_backdated_record_from_compromised_key` (refused) and
`held_record_from_compromised_key` (kept). `version_match_before_compromise`
and `compromise_before_sequence_rollback` pin that order; `replacement_online_key`
shows the new online key can re-sign the status.

## Catalog defaults (`ck-catalog-defaults/v2`)

One registry-wide document names CortexKit's default project memory pack for
each kind of work. `GET /v1/registry/defaults` serves `{schema, statement,
signature}`. The statement requires `schema`, `registry`, `root_id`,
`seq`, `issued_at` and `defaults`. Both `schema` fields are
`ck-catalog-defaults/v2`. `seq` is a positive safe integer and `issued_at` is
an RFC 3339 timestamp in whole seconds, in UTC with `Z`. The `defaults` object
maps canonical `@scope/domain` names to canonical `@scope/pack` names. A
missing kind has no default. An empty object clears the list.

The statement may also carry `titles` and `summaries`. Each maps a domain
listed in `defaults` to display text for that kind. A title holds 1 to 40
UTF-8 bytes. A summary holds 1 to 160 UTF-8 bytes. Both are plain text on one
line: no control characters (C0, DEL or C1), no U+2028 or U+2029, no
bidirectional formatting characters (U+061C, U+200E, U+200F, U+202A to
U+202E, U+2066 to U+2069), and no leading or trailing whitespace. Every key
in them must name a domain in `defaults`. Omit an empty map instead of
sending one. Readers show them only and never match a kind with them.

Verify the lowercase 128-digit hex Ed25519 signature over
`ASCII("ck-catalog-defaults/v2") || 0x00 || JCS(statement)` with the pinned root
named by `root_id`. The same signature does not verify with the `ck-status/v1`
or v1 defaults prefix. Refuse an unknown field, a wrong registry or a bad
signature. A signer not in the pinned root set refuses `key_unknown`, even if
the signer is a known online key. No online key statement is needed to verify
a defaults list.

Keep the last accepted statement. Refuse a lower `seq` or the same `seq`
with different canonical statement bytes as `feed_rollback`. An identical
replay is a no-op. The route returns 404 `defaults_unset` only when no
statement has ever been issued. If the client already holds a statement, a
404 `defaults_unset` does not clear it.

A mapping counts only if the named pack's newest non-blocked version is a
first-party `memory-profile` with `role: "project"` whose own `default_for`
lists that kind. Verify first-party status against the pinned CortexKit root;
the pack's name alone is not proof. If the pack fails any check, that kind
has no default and the rest of the statement stands. A default can fill in a
project with no recorded pack. It never moves a project that already has a
record. Only the person on an approving device can change that record.

`defaults/defaults-v2.json` replaces the byte-for-byte CLOUD v1 import with
locally generated cases. CLOUD re-records its own v2 samples from its real
routes. Here `sequence` applies `two_domains` (`seq: 1`) and then `clear`
(`seq: 2`); `replay` shows an identical `clear` is a no-op. `unset` is the 404
reply. `not_in_pack_default_for` is accepted, but the client uses no default
for the mapped kind because the root-certified pack's newest non-blocked
manifest does not list it. `with_install` is the accepted seq-2 list carrying
`install` with the four quick-session personas at `1.0.1`. `client_refusals`
covers `lower_seq`, `same_seq_different_bytes`, `unknown_field`,
`bad_signature`, `wrong_registry`, `online_key`, `install_missing_version`,
`install_name_outside_cortexkit`, `install_duplicate_name` and
`install_17_entries`. `defaults/display-text.json` has the accepted `with_titles`
case and the display refusals `title_too_long`, `summary_too_long`,
`title_with_newline`, `summary_with_trailing_space`, `title_not_string`,
`title_orphan_domain`, `empty_titles`, `title_with_c1_control`,
`summary_with_line_separator` and `title_with_bidi_override`.

`defaults/existing-project-keeps-record.json` is generated here, not imported
from CLOUD. `defaults_case` names the reply received after the project has
recorded a pack. `pack_case` names the supplied pack evidence, used here for
the kind that the pack *does* list. `expect.default` names the eligible
default, and `expect.project_pack` is the unchanged project record.

## Amendment 1 manifest checks

The registry checks the kind prefix only on a name's first publish. The
`plugin-` prefix is reserved, and later versions of the legacy
`@cortexkit/mutation-proof` skill can keep its unprefixed name.

Consumer checks, not in these vectors: `persona_layer_lowers_mandatory`,
`persona_chain_too_deep`, `persona_reference_kind`, and
`persona_delegate_mismatch` require a resolved package graph.

## Amendment 5 persona options

`persona-v2.json` accepts the minimal root with no `options`, an empty
`options` array, a `reply_style` option that selects `say` or `notify`, and an
option with no `message_tool` whose longer value title is exactly 40 UTF-8
bytes. Refusals pin the code `manifest_invalid` and the field for each case:

| Cases | Field |
| --- | --- |
| Unknown option or value member (`hint`) | `body.options[].hint` or `body.options[].values[].hint` |
| Non-object option, duplicate option ID, nine options | `body.options` |
| Non-object value, duplicate value ID, one or nine values | `body.options[].values` |
| Missing default, or default not among the values | `body.options[].default` |
| Invalid tool, mixed tool presence in one option, or tool choice in two options | `body.options[].values[].message_tool` |
| Invalid option or value ID | `body.options[].id` or `body.options[].values[].id` |
| Empty title, surrounding whitespace, 41-byte ASCII title, or tab in an option title | `body.options[].title` |
| 41-byte multibyte title or bidi control in a value title | `body.options[].values[].title` |

Layer redeclarations and tool conflicts across layers are consumer checks
(`persona_layer_option_changed` and `persona_message_tool_conflict`), not
publish checks in these manifest vectors.

## Amendment 6 GitHub skills

`github-skills.json` uses synthetic repositories. Its `references` and `bodies`
cases record `manifest_invalid` refusals with `expect.detail.field`:

| Cases | What they check |
| --- | --- |
| `valid_reference`, `repo_punctuation` | Lowercase GitHub names with full commit IDs and hashes; repository names can include `.`, `_` and `-`. |
| `malformed_owner`, `uppercase_repo`, `dot_repo`, `dot_dot_repo`, `invalid_skill_folder` | Name refusals at `body.skills[].skill`. |
| `missing_commit`, `short_commit`, `non_hex_commit`, `uppercase_commit` | Commit refusals at `body.skills[].commit`. |
| `missing_content_sha256`, `malformed_content_sha256`, `uppercase_content_sha256` | Hash refusals at `body.skills[].content_sha256`. |
| `unknown_reference_member`, `plugin_unknown_member` | Closed reference objects refuse the extra `hint` at `body.skills[].hint`. |
| `persona_github_and_catalog`, `plugin_github_and_catalog` | Both sources can mix in one body. Only the catalog skill is in `requires.packages`. |
| `persona_bad_name`, `plugin_bad_name` | Both body kinds refuse the malformed GitHub name at `body.skills[].skill`. |
| `persona_missing_commit`, `plugin_missing_commit`, `persona_missing_hash`, `plugin_missing_hash` | Both body kinds require each GitHub pin member and name it when absent. |
| `persona_catalog_commit`, `persona_catalog_hash` | A catalog skill refuses each GitHub pin member. |
| `persona_duplicate_skill`, `plugin_duplicate_skill` | Two commits of the same GitHub skill are duplicates, refused at `body.skills`. |

`content_hashes` supplies paths relative to the skill folder, Git modes, and
`bytes_base64`. `single_file` pins a listing with only `SKILL.md`.
`nested_executable_utf8` gives files out of order and pins a nested reference,
an executable script, binary file bytes, and two non-ASCII names whose UTF-8
order differs from their UTF-16 order. Both accepted cases record the exact
listing, including its final newline, and its `content_sha256`.
`symlink_entry`, `submodule_entry`, `control_byte_in_path` (LF) and
`delete_byte_in_path` (DEL) are refused as `skill_source_unsupported`.

## Amendment 19 skill packages

`skill-package.json` (schema `ck-catalog-v1/skill-package`) is generated here and
replaces `skill-retired.json`: skill packages in the standard folder are
accepted again, `kind_retired` is no longer sent, and the earlier retirement of
the `skill` kind is withdrawn. The cases are replayed at publish; tag
`ck-catalog-v1-skill-packages`.

Each skill case carries `manifest_text` (the exact `ck.json` bytes), `members`
(every archive member other than `ck.json` as `{path, content}` with UTF-8
`content`, whose byte lengths and SHA-256 digests equal `ck.json`'s `files`), and
`expect`. An accepted case has `expect` `{ok: true}`. A `SKILL.md` refusal has
`expect` `{ok: false, status: 422, error: {code: "manifest_invalid", detail}}`
with `detail` exactly `{document, field, reason}`: `document` is `"SKILL.md"` and
`field` is an RFC 6901 pointer (`""` for the whole document). A refusal of
`ck.json` itself uses the same `expect` wrapper, with `detail` `{field}` in
dotted notation only. Compare status, code and detail, never a message.

Unless a row says otherwise, a skill case is `@example/skill-greeting` `1.0.0`
with `body` `{entry: "SKILL.md", audience: "user", scripts: []}`, empty
`requires.packages`, `requires.capabilities` `[]`, a `title` and `summary`, and
`members` `SKILL.md` (front matter `name: greeting` and a non-empty
`description`), `scripts/greet.sh` and `references/phrases.md`. `title` is the
display name, `summary` says what the skill does and front-matter `description`
says when to use it, so the three texts differ.
Every refusal differs from that layout in exactly one fault; `files` always
match `members`, so `files_mismatch` never comes first. These are publish checks
run after the replay answer: an identical re-send of a version accepted earlier
keeps its replay answer.

| Cases | Expected publish outcome |
| --- | --- |
| `valid_skill` | Accepted: `SKILL.md`, one file in `scripts/` and one in `references/` (not named in `body.scripts`), `body` as above. |
| `valid_unprefixed_name` | Accepted: later version `1.1.0` of `@example/mutation-proof`, a name published without `skill-`. Front-matter `name` is `mutation-proof`, the whole short name (a `skill-` name uses the short name without `skill-`). |
| `valid_description_1024_code_points` | Accepted: `description` is exactly 1,024 Unicode code points as written (`é`, then `😀` above U+FFFF, then `x` padding). Its UTF-16 length is 1,025 and its UTF-8 length 1,028, so a reader counting UTF-16 units or bytes refuses it. |
| `valid_front_matter_8192_bytes` | Accepted: exactly 8,192 bytes between the opening and closing `---` lines, padded by one YAML comment over valid metadata. |
| `name_missing` | `SKILL.md`, `""`, `member_missing`. |
| `name_not_string` | `SKILL.md`, `/name`, `wrong_type` (`name: 1`). |
| `name_catalog_mismatch` | `SKILL.md`, `/name`, `catalog_mismatch` (`name: other-greeting` instead of `greeting`). |
| `description_missing` | `SKILL.md`, `""`, `member_missing`. |
| `description_not_string` | `SKILL.md`, `/description`, `wrong_type` (`description: 1`). |
| `description_empty` | `SKILL.md`, `/description`, `length_out_of_range` (`description: "   "`, empty after trimming). Trimming only decides emptiness; length is counted on the value as written. |
| `description_1025_code_points` | `SKILL.md`, `/description`, `length_out_of_range` (1,025 code points with the same leading `é😀` and `x` padding). |
| `no_front_matter`, `front_matter_alias`, `front_matter_anchor`, `front_matter_custom_tag`, `front_matter_duplicate_key`, `front_matter_list` | `SKILL.md`, `""`, `front_matter_invalid`. The plugin vectors' broken-front-matter faults: no front matter, alias `*example`, anchor `&example`, custom tag `!example`, a duplicate `name` key, and a top-level sequence. |
| `front_matter_8193_bytes` | `SKILL.md`, `""`, `too_large` (8,193 bytes between the `---` lines, one comment byte more than `valid_front_matter_8192_bytes`). |
| `entry_not_skill_md` | `ck.json` refusal: `manifest_invalid` at `body.entry` (`references/phrases.md`, a listed member, instead of `SKILL.md`). |
| `scripts_not_empty` | `ck.json` refusal: `manifest_invalid` at `body.scripts` (`[{path: "scripts/greet.sh", runs_with: "bash"}]`, a listed file and otherwise valid script entry). Scripts in `scripts/` are ordinary files and grant no right to run. |
| `requires_packages_not_empty` | `ck.json` refusal: `manifest_invalid` at `requires.packages` (`{"@example/skill-notes": "^1"}`). `requires.capabilities` may still name capability tokens. |
| `persona_names_catalog_skill` | Accepted (`{ok: true}`), unchanged from Amendment 7: a persona v2 body naming catalog skill `@example/skill-notes` with a matching `requires.packages` range, and no `members` list. It is not resolved or fetched. |

One rule stays covered by the plugin vectors rather than repeated here: invalid
UTF-8 in `SKILL.md` (`agent-plugins-v1/invalid-skill-not-utf8`) is refused
`front_matter_invalid` at `""`, and `members` above carry UTF-8 text. `generate.ts`
checks every case with its reference checker and stops on any mismatch with
`expect`; `generate.test.ts` also runs the one shared front-matter checker over
all `agent-plugins-v1` skill files and checks it reproduces every plugin skill
front-matter outcome (with `folder_mismatch` for a bundled skill's name mismatch).

## Amendment 8 connectors with tools from the server

A plugin's `body.connector` may carry `tools: "from_server"`. Its connector file
then lists no tools: Service Connections labels each one from the server's MCP
annotations at first connect, and holds a new or changed tool until the person
approves it. Such a connector has no `actions`, and `auth.oauth_profile` may name
the vault's generic `mcp` profile. Without `tools`, `actions` stays required.

`plugin.json` pins four cases. `plugin_tools_from_server` is accepted.
`plugin_tools_from_server_with_actions` (both members) refuses `manifest_invalid`
at `body.connector.actions`, as `plugin_connector_missing_actions` already does
for neither. `plugin_tools_unknown_value` and `plugin_tools_not_a_string` refuse
`manifest_invalid` at `body.connector.tools`: the member has the one value
`"from_server"`. The value is checked before the pairing with `actions`, so
`plugin_tools_unknown_value_with_actions` also refuses at `body.connector.tools`. The registry never parses the connector file. Service
Connections' install check refuses a package whose `tools` disagrees with its
connector file, and a `from_server` connector above tier S2 or with a transport
other than `mcp_remote`.

The accepted case's `browse_entry_plugin` is the browse entry's `plugin` member:
`{"tools": "from_server"}` in place of the `{reads, writes}` counts a listed
connector carries. A plugin without a connector still has no `plugin` member.

## Amendment 12 package titles

`manifest.json` pins the optional top-level `title` on every package. A title
holds 1 to 64 UTF-8 bytes, with no leading or trailing whitespace and none of
the display-text controls (C0, U+007F to U+009F, U+2028, U+2029, and the bidi
controls U+061C, U+200E, U+200F, U+202A to U+202E and U+2066 to U+2069).
Readers show the title in place of the package name; nothing keys on it.

| Case | Expected publish outcome |
| --- | --- |
| `manifest_title_persona` | Accepts a persona with `title: "Code and web"`; the browse entry copies the title. |
| `manifest_title_flow` | Accepts a flow with a title; the browse entry copies the title. |
| `manifest_title_empty`, `manifest_title_65_bytes`, `manifest_title_leading_space`, `manifest_title_trailing_space`, `manifest_title_newline`, `manifest_title_bidi` | `manifest_invalid` at `title`. |
| `manifest_title_64_bytes_utf8` | Accepts exactly 64 bytes of UTF-8; the count is in bytes. |
| `manifest_title_65_bytes_utf8` | `manifest_invalid` at `title`: 65 bytes counted in bytes. |

## Amendment 13 defaults install list

`ck-catalog-defaults/v2` gains an optional `install`: an array of
`{name, version}`, at most 16 entries. Each name follows the published-name
grammar and is in scope `@cortexkit`; each version follows the package version
grammar and names an exact version. Names are unique within the list. A
malformed entry, a name outside `@cortexkit`, a duplicate name or more than 16
entries is refused `statement_invalid`. Every core part (major, minor, patch) is at most 2^53 - 1 everywhere a version appears. The first list with `install` is seq 2.

| Case | Expected outcome |
| --- | --- |
| `with_install` | Accepts the seq-2 list with `install` naming `@cortexkit/persona-session`, `persona-session-chat`, `persona-session-code` and `persona-session-code-web` at `1.0.1`. |
| `with_install_max_safe_integer` | Accepts the seq-2 list with `install` naming `@cortexkit/persona-session` at `9007199254740991.0.0`. |
| `install_missing_version`, `install_name_outside_cortexkit`, `install_duplicate_name`, `install_17_entries`, `install_version_above_safe_integer` | `statement_invalid` at `install`. |

## Amendment 14 fork origin

`manifest.json` pins the optional top-level `forked_from` on every package.
It records the package a fork was copied from: `{"name": "<published package
name>", "version": "<exact version>"}`. Both members are required when it is
present and no other member is allowed. The name follows the published-name
grammar in any scope; the version follows the package version grammar and
names one exact version, with every core part at most 2^53 - 1. The registry
does not fetch or check the origin at publish, and nothing keys on it. It is
publisher-claimed attribution, not an extends, requires, install, trust or
permission signal; readers may show it as "Forked from <name> <version>".
A fork of a fork names the package it was copied from, not the first one.

| Case | Expected publish outcome |
|---|---|
| `manifest_forked_from_persona` | Accepts a persona forked from `@cortexkit/persona-swe-head` `1.2.0`. |
| `manifest_forked_from_other_scope` | Accepts a persona forked from `@acme/persona-writer` `3.1.4`. |
| `manifest_forked_from_legacy_name` | Accepts a persona forked from the legacy unprefixed `@cortexkit/mutation-proof` `1.0.0`. |
| `manifest_forked_from_flow` | Accepts a flow with `forked_from`. |
| `manifest_forked_from_not_object`, `manifest_forked_from_null` | `manifest_invalid` at `forked_from`. |
| `manifest_forked_from_missing_name`, `manifest_forked_from_bad_name`, `manifest_forked_from_noncanonical_name` | `manifest_invalid` at `forked_from.name`. |
| `manifest_forked_from_missing_version`, `manifest_forked_from_range_version` (`^1.2.0`), `manifest_forked_from_version_above_safe_integer`, `manifest_forked_from_overlong_version` | `manifest_invalid` at `forked_from.version`. |
| `manifest_forked_from_extra_member` | `manifest_invalid` at `forked_from.extra`. |

## Amendment 15 plugin OAuth scopes

`plugin.json` accepts optional `body.connector.auth.scopes` with OAuth in both
tool modes. It is an unordered set of 1–64 distinct strings, each 1–256 bytes
of RFC 6749 scope-token bytes (`%x21 / %x23-5B / %x5D-7E`): printable ASCII
without spaces, double quotes or backslashes. Browse entries do not change.

The refusal cases pin `manifest_invalid` at `body.connector.auth.scopes` for
non-OAuth methods, non-arrays, empty arrays and more than 64 entries. Invalid
entries and duplicates name the indexed entry; shape and count checks precede
entry checks, which precede duplicate checks. The limits and precedence cases
also pin these boundaries and ordering.

## Amendment 16 app commands in abilities

`app-commands-v1/` is Cerebellum's app-command review set, copied byte for byte
from the `cerebellum` repository at revision `642453dfb51d` (source tree
`25682853` of `crates/cerebellum-ability/tests/vectors/app-commands-v1`), with its own
`README.md`, `registry.json` (the host command list) and a `SHA256SUMS` over its
101 files. It holds 38 cases: 23 manifest cases, 6 join cases and 9 draft cases.
The `-r3` tag corrects the capability tag in two review-only examples
(`invalid-join-name`, `invalid-manifest-protected-name`) so it matches the
package name; earlier tags keep their bytes.
The registry checks the command declaration and the `ability.json`/`ck.json`
join at preview and publish, refused `manifest_invalid` with
`detail` `{document, field, reason}`. The draft cases test Cerebellum's command
decoder only. `generate.ts` doesn't produce this set; its own `SHA256SUMS`
pins it.

`ability-package.json` includes `ability_with_manifest_join`, whose `ability_file` supplies the exact ordinary manifest bytes for a matching ability publish.

### App commands v2 (Amendment 16, section 33.5)

For section 33.5 of the CK catalog contract v1, `app-commands-v2/` is copied
byte for byte from Cerebellum's
`app-commands-v2` tag at commit `196e9a79c8f9cef071b5f3a1444a63bca8f2834e`.
Its `SHA256SUMS` has SHA-256
`f0910fe2c9f331690833172e5b017ce20a1e25837c88f4704e7976a95cd2a771` and
pins the corpus, including its 22 case folders. The v1 corpus remains unchanged;
its two-identical-entries refusal is superseded by v2's `binding_duplicate`.

## Amendment 17 plugins on the Agent Plugins standard

`agent-plugins-v1/` holds 110 whole packages (8 accepted, 102 refused) for
plugins that carry an Agent Plugins 1.1.0 folder: `plugin.json`, at most one
remote `streamable-http` server in `mcp.json` with the `io.cortexkit` server
extension, bundled `skills/`, and no hooks. `body.connector` is gone. Any
publisher may publish a plugin with a server. Each refusal has one fault,
except for the r5 case that checks which of two faults is reported first;
archive documents refuse with `{document, field, reason}`, `ck.json` faults
with `{field}`. See that folder's README for the layout and outcome shapes,
and its `SHA256SUMS` for the pinned bytes.

## Persona v1 inheritance

A v1 persona's `extends` may name a canonical `@scope/name` listed in
`requires.packages`, or it may be `builtin:alfonso`. Alfonso is the only
supported built-in role. A built-in is not listed in `requires`, fetched,
or treated as a resolver reference. The v2 body refuses `builtin:alfonso`.

Only `extends` accepts a `builtin:` value. `memory_profile`, `skills`,
`flows`, and `delegates_to` refuse it.

Each standalone `persona_body_cases` entry in `record.json` has a `name`,
the `body` and `requires` under test, and an `expect` result.
Each manifest refusal `field` names the full path from the manifest root, such
as `body.extends` or `requires.packages`. A member's field uses `[]`
(`files[].path`, `body.scripts[].path`), and a failure of the container names
the container (`files`, `body.scripts`).

The resolver case carries the built-in in `body.extends`, not in `refs` or
`requires.packages`. The resolver selects only the root persona.

## Publish refusals

`refusals/refusals.json` is copied without changes from `cortexkit-cloud`
commit `0350cc8d496855a56c4c624adcacdee08b49559a`, at
`test-vectors/catalog-refusals-v1/refusals.json`. CLOUD recorded it from the
real publish handler running under its TEST-ONLY publisher key, so each case
pins the full request (method, path, the `CK-Record` and `CK-Signature`
headers, and the archive bytes as base64) and the full reply (status,
`Content-Type`, body bytes). A refused publish writes nothing, so the vectors
carry no feed or version rows to check.

Each of the six cases is otherwise valid and signed, with exactly one defect,
so every reply is a 422 `manifest_invalid` naming the defective field:

- `bad-files-path`: `files[0].path` is `../x`, which escapes the package, so
  the reply names `files[].path`.
- `bad-files-sha256`: `files[0].sha256` is not 64 lowercase hex, so the reply
  names `files[].sha256`.
- `bad-files-bytes`: `files[0].bytes` is negative, so the reply names
  `files[].bytes`.
- `files-not-array`: `files` is not an array, so the reply names `files`.
- `bad-scripts-path`: `body.scripts[0].path` is not listed in `files`, so the
  reply names `body.scripts[].path`.
- `scripts-not-array`: `body.scripts` is not an array, so the reply names
  `body.scripts`.

`refusals/refusals.test.ts` pins these six spellings against the recorded
replies.

## Unknown manifest members

A `ck.json` manifest with an unknown member is refused `manifest_invalid`
naming the member's dotted path: the bare member name at top level,
`requires.<name>` inside requires, `body.<name>` inside the body,
`body.scripts[].<name>` inside a skill's script entry, and `files[].<name>`
inside a files element. Byte counts must be written as plain non-negative
integers no larger than 2^53 - 1; violations are refused at `files[].bytes`.
Input that is not valid JSON text or whose top level is not an object is
refused at `json`. The motivating case is a flow manifest carrying
`"flow_version": 1` at top level: that version belongs to the signed record
the approval binds, not to the manifest.

`unknown-member.json` is generated here, not imported. Each case carries the
manifest bytes under test and the expected `code` with its `detail.field`:

- `flow_top_level_flow_version`: the script flow's manifest plus
  `flow_version`, refused at `flow_version`.
- `flow_unknown_body_member`: the script flow's body plus a persona/role
  `prompt` member, refused at `body.prompt`.
- `flow_unknown_files_member`: the script flow's first files element plus a
  tar `mode`, refused at `files[].mode`.
- `manifest_truncated_json`: cut manifest bytes that are not JSON, refused at
  `json`.
- `manifest_top_level_array`: valid JSON whose top level is an array, refused
  at `json`.
- `skill_unknown_script_member`: the skill's first script entry plus a
  `timeout`, refused at `body.scripts[].timeout`.
- `skill_file_bytes_fractional`, `skill_file_bytes_exponent`, and
  `skill_file_bytes_negative_zero`: the skill's first byte count written as
  `1.0`, `1e0`, and `-0`, respectively, refused at `files[].bytes`.
- `skill_file_bytes_above_safe_integer`: the first byte count written as
  `9007199254740992`, refused at `files[].bytes`.
- `skill_summary_unpaired_surrogate`: the skill's summary set to `"\ud800"`,
  refused at `json`.

## Publish history and card proof

The `kind_prefix` fixtures in `names.json` check single publishes, not a
sequence that can establish a binding. A first publish with the wrong prefix
refuses `name_kind_mismatch` on `name`. After a skill is first published as
`@cortexkit/skill-work-tool` at `1.0.0`, publishing `1.1.0` of that name with
`kind: "flow"` refuses `name_kind_mismatch` on `kind` instead.

`plugin.json` also checks individual manifests. If
`@cortexkit/plugin-linear-issues` first publishes `1.0.0` with
`plugin:cortexkit.linear_issues/v2`, a subsequent publish of `1.1.0` with
`plugin:cortexkit.linear_issues/v1` refuses `capability_version_lowered` on
`body.capability.tag`. The connector manifest and guide formats, and whether
the action counts match the manifest, are Plexus install checks, not registry
manifest checks.

`ability-package.json` uses the same manifest and outcome format as
`plugin.json`: `expect.field` is the publish refusal's `detail.field`. A
`previous_publish` names the accepted case to publish first for the tag-version
check. In `ability_all_platforms` and `ability_namespace_and_guide`,
`browse_entry_ability` is only the browse entry's `ability` member: action counts,
platforms, and `namespace` copied from the manifest. The namespace is required,
is 1–32 bytes matching `[a-z][a-z0-9_]*`, and cannot be `constructor`,
`prototype`, or `then`. It need not be unique across packages.

Each case's `guide_file` gives its archive path and `bytes_base64`, separate from
the path, digest, and size in `ck.json`. Base64 preserves the exact bytes even
when they are not UTF-8. The registry checks that the guide is non-empty UTF-8,
at most 16,384 bytes, and contains the namespace as a case-sensitive byte
substring. The module and `ability.json` remain synthetic placeholders. At
install, Cerebellum checks that the guide names every operation, and Entorhinal
refuses packages that don't support the current platform.

| Amendment 11 case | Expected publish outcome |
| --- | --- |
| `ability_namespace_and_guide` | Accepts a 32-byte namespace and a guide that names it; the browse entry copies the namespace. |
| `ability_namespace_missing`, `ability_namespace_uppercase`, `ability_namespace_leading_digit`, `ability_namespace_over_32_bytes`, `ability_namespace_then` | `manifest_invalid` at `body.ability.namespace`. |
| `ability_guide_empty`, `ability_guide_over_16_kib`, `ability_guide_invalid_utf8`, `ability_guide_missing_namespace` | `manifest_invalid` at `body.capability.guide`. |
| `ability_guide_namespace_wrong_case` | `manifest_invalid` at `body.capability.guide`: `Calendar` is not a match for `calendar`. |

An identical re-send of a version published before Amendment 11 still gets
the §8.2 answer (HTTP 200 with the prior publish response), because replay runs
before the new checks.

In `card-proof.json`, the oversized reply shows what the flow consumer sends,
and `expect` shows Entorhinal's refusal. Entorhinal files no card for that
reply. The status examples show stored facts under `facts.prefrontal` when
Entorhinal knows the card; an unknown card returns only `state`.

## Install-card picks

In `card-picks.json`, `expect` shows the outcome for the accompanying `request` or consumer `reply`. The Approve refusals (`pick_invalid` and `card_changed`) answer the call without settling the card. Entorhinal files no card for either size refusal.

- `check_answer_with_picks`: the example consumer reply carries calendar and room pickers.
- `served_card`: Entorhinal serves the stored picks and the lowercase SHA-256 of their JCS bytes.
- `approve_answer`: the app echoes the digest and answers every section, selecting two calendars and one room.
- `approve_answer_empty_optional_section`: the sibling `served_card` makes the room picker optional (`min: 0`); the app echoes that card's digest and sends `digest: []` for the room selection.
- `decline_answer`: decline is accepted without selections or a digest.
- `card_changed`: a stale approval digest is refused; the sibling `served_card` shows the re-read with one selected calendar removed and a new digest.
- `pick_invalid_unknown_id`: approval names a calendar that was not offered.
- `pick_invalid_duplicate_id`: approval repeats one offered calendar ID.
- `pick_invalid_too_many_picks`: approval selects two rooms where only one is allowed.
- `pick_invalid_missing_required_section`: approval omits the required room selection.
- `card_picks_too_many_sections`: the consumer reply contains 17 sections.
- `card_picks_too_many_options`: the consumer reply contains 501 options across two sections, each within the 500-option limit.
- `card_status_approved`: the approved status returns `selections.prefrontal` beside the existing facts.

## How they were generated

One script writes the local vectors and updates `SHA256SUMS` and the checksum
table with Bun and `node:crypto`. It checks the pinned checksum of the imported
CLOUD publish-refusal vectors but never rewrites their bytes:

```sh
bun test-vectors/ck-catalog-v1/generate.ts          # rewrite the files
bun test-vectors/ck-catalog-v1/generate.ts --check  # exit 1 on drift
```

- **Hashes** are SHA-256 from `node:crypto`, lowercase hex, over UTF-8 bytes.
- **Canonical JSON** comes from the JCS serializer in `generate.ts`, written to
  RFC 8785: property names sorted by UTF-16 code units, strings escaped as
  ECMAScript `JSON.stringify` does (lone surrogates refused), numbers in
  ECMAScript form. Signed documents hold only safe integers, so a conforming
  implementation never has to format a non-integer.
- **Signatures** are Ed25519 (RFC 8032, deterministic) from `node:crypto`, over
  `domain tag || 0x00 || JCS bytes`. The domain tag is the document's schema
  string, for example `ck-record/v1`, `ck-status/v1`, `ck-registry-key/v2`
  or `ck-catalog-defaults/v2`. Signatures are encoded as 128 lowercase hex
  digits. The vectors include the signing input in hex.
- **Archives** come from the small ustar writer in `generate.ts`: regular files
  only, mode 0644, uid and gid 0, mtime 0, `ck.json` first. `archive.json` →
  `writer` spells out every header byte. Two archive cases (exactly 1,000 and
  1,001 members) are too large to print, so they carry a `build` recipe (the
  valid archive plus empty members `pad/0001`, `pad/0002`, ...) with the SHA-256
  and length of the result; rebuild them with the same writer and compare the
  digest. Archive cases test the reader only: their padding members are not
  listed in `ck.json`, which the later `files_mismatch` check would catch.
- **Expected outcomes** (refusal codes, picks, apply results) are written by
  hand in the case tables of `generate.ts`. The generator then recomputes each
  one with its reference verifier, reader, applier or resolver and stops if
  the two disagree, so a file cannot record a mistake of the reference code
  without someone also writing that mistake down by hand.
- **Status-request time** is registry-assigned, not part of the signed statement.
  Cases use `default_request_time` unless they carry a `request_time` override.
  The finite-certificate status cases use the root-certified key from `bounded_cert`
  in `statements.json`, a certificate with a finite validity period.

The check runs in the repository's TypeScript test gate: `bun test` from the
repository root picks up `generate.test.ts`. To run it alone:

```sh
bun test test-vectors/ck-catalog-v1/generate.test.ts
```

## Checksums

`generate.ts` rewrites the table below and `SHA256SUMS` from the same hashes;
the check fails if either list is stale.

<!-- sha256:begin (generated by generate.ts) -->
| File | sha256 |
| --- | --- |
| names.json | `1ac3168c15c6ef734a02bd1cafd1cf308360a52880a2ffcdba130ff6a7a1c62a` |
| persona-v2.json | `1a027f4521fefc23fb9477b5899208dadddf0411973dc82da8087c67e446ed16` |
| role.json | `16b8012858a3fca59457977de4cd81e7efe22de1daedf4e907c32e7b7061c9ae` |
| plugin.json | `6cdb50f86dedf95e32845a955e3b188cc68c914d1d5e34429b1681432b3aca28` |
| github-skills.json | `fd520034083d8b852b13fd548d7c9cb54199cf39ecfdbe3388b9ab70d0703a6e` |
| skill-package.json | `3cb24fe7f4b4d92b51135817b0b28a8fde8f8b034c34be116be995ebf46c2e8d` |
| ability-package.json | `44ee53ce09bfa54005a7a941c5efb5bb982fcc2aefadbd53727144d81acb331a` |
| card-proof.json | `9bbecce313cdf4e41019061b15d74e066d52386c7660d1a146558aa35cef6ab1` |
| card-picks.json | `73d6c552213fa486f7ba0a1555e5235fd59918f5b8f203c754c52a79075fb884` |
| record.json | `8941aeebcf3f6d02fdc2f7bd19fd7eec2198e36011ea1440b8075e318fb3fea9` |
| archive.json | `c5f094673fb42bd3b2793bd15459a4cc19f624ab154378ef6e17aa927c45be40` |
| status.json | `8de064d7d6fd5e43bfe9f89b1fc3c149bf457aa857036b914679f0fbf0437d37` |
| statements.json | `4a891bf81ae3ff968439a335779fef5cc07ece5ebaa39cf4bc95b390cbdb4748` |
| resolver.json | `a5b4bfd59dfe686cc8b934143144206bf4cee333c372ae848016e90af89c03ed` |
| starter-bundle.json | `0a7360f1440f6b0c1d60d971aabc5f7255e1cfa7a4bdc17702d67f61a175a0b2` |
| unknown-member.json | `1d9b3d808b1f3e3980f9e348399c26471dd53384f82fb0be142fe68f4dc8961d` |
| manifest.json | `3c2666127a5ee6992e9b6b6aaafa8a3634a07258226200d3718c778794836d39` |
| defaults/defaults-v2.json | `74706c6d5310150132c033d01b580dcf23e332930dc65983b62a277ce4c0f5a7` |
| defaults/existing-project-keeps-record.json | `218a15e9848efb3a720192305f3f1ab0e70de7a80d9b485436a9bafc8a749b63` |
| defaults/display-text.json | `1a76b792ca4bf921262b0cf3707e0dc4d06a13258eed16495d3f93827e013352` |
| refusals/refusals.json | `7f761655f34d1f1694e7323d8cfd3aab21debb7baba9b0ec9f99d6e2eddc618a` |
<!-- sha256:end -->
