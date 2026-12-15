# Served project resolution v1

These vectors capture entorhinal's real `ProjectsHandler` replies for project path resolution, durable project-id lookup, owned GitHub remote lookup, and enumeration. The fixture uses fixed project/workspace ids, clock `700`, and module incarnation `0123456789abcdef`. It creates checkout and linked-worktree metadata under a scratch root; the linked worktree uses the `.git` file, gitdir, and `commondir` layout used by entorhinal's binding tests.

Every path that a reply can name is explicitly mapped to a complete `/fixture/...` spelling so neither the host's temporary-directory spelling nor Windows separators affect the checked-in bytes. Registered paths are canonicalized first, including macOS's `/var` to `/private/var` resolution. The implicit ids are re-derived from those normalized canonical paths. The registered root's generated registration epoch is normalized to `00000000000000000000000000000001`; its checkout incarnation token is seeded with the fixed 64-hex value recorded in the reply. The remote-lookup fixture seeds the same token, although its replies do not expose it. The vector replies otherwise preserve the handler's exact UTF-8 response bytes, including the `result` envelope and key order.

## Route

The management surface sends these project operations to module `entorhinal` (`docs/module-surface.md`, **Projects**). The request is the full `{method, params}` envelope, with `method` set to `resolve`, `resolve_project_id`, `resolve_remote`, or `enumerate`. Successful handler replies have a `result` envelope; refusals have `code`, `message`, and `detail`.

The `resolve` request parameter `canonicalRoot` is named for its usual input, a project's canonical root path, but accepts **any absolute path**, including paths that are not registered roots or repository roots. The reply also has a `canonicalRoot` field, which holds the canonical form of the queried path.

## Admission

These reads are open to every principal, including flow-scoped routes. `ProjectsHandler::admit_with` in `crates/entorhinal-module/src/main.rs` applies the general permission, flow-write, and write-authorization checks before dispatch. The permission gate passes unlisted query methods, and flow-scoped routes refuse mutations rather than these reads.

## Versions

The original `resolve.json`, `resolve-project-id.json`, and `enumerate.json` capture replies from entorhinal module version **0.1.28**. The additional `resolve-root-records.json` and `resolve-remote.json` replies were captured from **0.1.46**; regenerating with that version also preserves the original files byte for byte. `enumerate-file-ids.json` was captured from **0.1.61**, which adds `fileId`; every other file is unchanged by it. `resolve-root-keys.json` and `enumerate-root-keys.json` were captured from **0.1.73** with a separate fixture; all six earlier files remain unchanged.

Workspace approval adds `enumerate-workspace-approval.json` and adds only the workspace's `approval` member to `enumerate-file-ids.json`. The other JSON samples are byte-identical.

## Files and fields

Each JSON file is an array of records with these fields:

- **`request`**: the complete `{method, params}` request object. `resolve` uses `params.canonicalRoot`; its malformed request omits it. `resolve_project_id` uses `params.projectId`. `resolve_remote` requires `params.owner` and `params.repo` (no aliases); its malformed request uses `{}`. `enumerate` uses empty params `{}`.
- **`principal`**: the reserved module principal that opened the read route, always `{"kind":"reserved","moduleId":"phone"}` in these records.
- **`reply`**: the exact successful response bytes embedded as JSON, or the refusal outcome. Successful responses are `{ "result": ... }`; refusals are `{ "code", "message", "detail" }`. `detail` is `null` when the handler supplied no details. The malformed `resolve` and `resolve_remote` requests are refused with code `invalid_params` for missing fields `canonicalRoot` and `owner`, respectively.

For every successful `resolve`, the result includes `projectId`, `via`, `gone`, `generation`, and the handler-added `incarnation`. `workspaceId`, `workspaceRoot`, and `projectName` are `null` when the path has no corresponding workspace or project metadata. `canonicalRoot` is the canonical queried path. Root-record mode adds `matchedRoot`, `sourceRoot`, `rootRecords`, and `bindingStatus`; fields that do not apply are `null`, and `rootRecords` is an empty array when there are no matching records. A `via: worktree` result omits those root-record fields and includes `worktreeOf`; `worktreeOf` is otherwise absent.

A root record includes `root`, `remotes`, `identity`, `incarnation`, `registrationEpoch`, and `approval`. `incarnation` and `registrationEpoch` are `null` unless the identity is `bound`. When bound, the incarnation is an opaque `token` for both Git checkouts and plain folders. Optional `remotesError`, `rootKey`, and `rootKeyMismatch` are omitted when unavailable. `approval.journalSeq` is `null` until approval has a journal entry.

`rootKey` is a machine-neutral `{kind, rootKey}` object identifying a root within a project. The root-key fixture enables the identity log, which records project identities and root-key assignments for replay across computers, through the store's `prepare_enable`, `begin_enable`, and `finish_enable` paths. It then registers one project with two roots and the operator label `operator-assets`. An owned GitHub remote takes precedence over the label: `/fixture/remote-checkout` gets `{"kind":"remote","rootKey":"example-org/widgets"}`, while `/fixture/label-checkout`, which has no remotes, gets `{"kind":"label","rootKey":"operator-assets"}`. These roots are unbound and unapproved; having a key does not assert a checkout binding or permission to run work. Callers can match the project id together with this key across computers rather than comparing local paths.

`rootKeyMismatch` is `false` while the recorded key agrees with the current owned remotes (or the label when there is no owned remote). After the fixture calls the public `set_owned_remotes` path to transfer ownership from `origin` to `upstream`, the remote root still carries its recorded `example-org/widgets` key, but its current owned remote is `example-upstream/widgets`, so `rootKeyMismatch` is `true`. No SQL edits are needed to produce this state. The label root is unchanged.

The root-record examples cover `unbound` (registered but not bound), `bound`, `replaced` (the checkout token no longer matches its binding), `retired`, and `unverifiable`. `retired` is served by `resolve` through `via: containment`: a linked worktree's attached container retains an old source binding epoch after the source checkout is replaced and rebound. Registered-root records themselves never use `retired` (`crates/entorhinal-core/src/binding.rs`, `root_record` and `worktree_record`).

Each populated `remotes` entry includes `name`, `owner`, `repo`, and `owned`. The invented GitHub remotes demonstrate the default ownership rule: `origin` is owned, while `upstream` is not. A config containing invalid UTF-8 is unreadable on every supported host, including privileged test runners; its root record has empty `remotes` and a `remotesError` string instead of silently omitting the error.

A successful `resolve_project_id` result always includes `projectId`, `via`, `gone`, `generation`, and the handler-added `incarnation`. The records cover `current`, `alias`, and unknown-id `gone` results.

A successful `resolve_remote` result always includes `status`, `generation`, and the handler-added `incarnation`. `status: found` additionally requires non-null `projectId` and `root`; `status: ambiguous` requires non-null `projectIds`, a sorted list of distinct matching project ids, not roots. Those shape-specific fields are omitted from the other statuses; `status: none` includes neither. Only owned GitHub remotes match (by default `origin`), with ASCII case-insensitive owner/repo comparison. Registration refuses an already owned repository, so the ambiguous example registers different repositories first, then changes one checkout's current config to match the other. A config that becomes unreadable is skipped rather than causing a `remotes_unreadable` refusal or adding an error field; the before/after records show its repository disappearing while another root still matches (`crates/entorhinal-core/src/mutations.rs:668-676`; `crates/entorhinal-core/src/ownership.rs:142-174`).

A successful `enumerate` result includes `workspaces`, `projects`, `generation`, and the handler-added `incarnation`. Workspace entries contain `name`, `root`, and `workspaceId`; `root` is `null` when no workspace root is set. Project entries contain `projectId`, `name`, `roots`, `implicit`, `refKind`, and `rootRecords` in this root-record-enabled fixture. `workspaceId` is omitted for unplaced projects. `deviceFingerprint` and `lastRouteActivityMs` are omitted when unavailable. Empty `roots` and `rootRecords` are represented as arrays.

`enumerate` also gives each workspace with a `root`, and each of its root records, a `fileId`: the folder's file-system identity, read from disk when the request is served. It is an opaque string compared only for equality, built as `cortexkit-project-identity`'s `file_id_unix` (`unix:<dev>:<ino>`) or `file_id_windows` (`windows:<volumeSerial>:<fileIndex>`) build it, in decimal. It is omitted when the folder cannot be read, and it never appears in `resolve` replies. It lets a caller notice that a path now names a different folder, including workspace roots and plain folders, which have no checkout token. The real values differ per machine and per run, so `enumerate-file-ids.json` replaces each with a fixed value of the Unix form (`unix:1:100`, `unix:1:101`, `unix:1:102`), and the generating test checks the served values against the shared crate's format. `enumerate-root-keys.json` applies the same check and normalization, using `unix:1:100` and `unix:1:101` for its two roots.

A workspace entry with a `root` has `approval: {journalSeq, state}` even if its `fileId` is unreadable. It is `approved` only while the folder's current `fileId` matches the id recorded at `journalSeq`; otherwise it is `unapproved` with a null `journalSeq`. Entries without a root omit `approval`.

The implicit path id `pj-implicit1-30f9d5fcd6aa4ef2` demonstrates the derivation: BLAKE3 of the canonical path's UTF-8 bytes, taking the first 8 digest bytes as 16 lowercase hexadecimal characters and prefixing `pj-implicit1-`. The alias input is the corresponding id for `/fixture/alias-source`.

- **`resolve.json`**: exact registered root (`via: root`), its subfolder (`via: walk`), an external linked worktree (`via: worktree`, with `worktreeOf`), an unregistered implicit directory, a removed registered root (`gone: true`), and the missing-`canonicalRoot` refusal.
- **`resolve-root-records.json`**: five additional `resolve` records, in order: `/fixture/remotes-checkout` unbound with two remotes; `/fixture/unreadable-config-checkout` unbound with `remotesError`; `/fixture/remotes-checkout` bound and approved with two remotes; the same checkout replaced with two remotes; and `/fixture/attached-worktrees/retired-worktree` retired through containment, retaining the source's two remotes. A separate file and fixture preserve every byte and generation in the three original files, including all of `resolve.json`.
- **`resolve-root-keys.json`**: three `resolve` records, in order: `/fixture/remote-checkout` with its owned-remote key; `/fixture/label-checkout` with its operator-label key; and `/fixture/remote-checkout` after changing owned remotes, retaining the original key with `rootKeyMismatch: true`. Every reply includes both roots of `pj-root-keys`.
- **`resolve-project-id.json`**: a current project id, an implicit id retained as an alias after promotion, and an unknown id (`via: gone`, `gone: true`).
- **`resolve-remote.json`**: eight records, in order: found `example-org/widgets`; none for `example-org/missing`; ambiguous `example-org/shared` after a registered checkout's config changes; case-insensitive found `EXAMPLE-ORG/WiDgEtS`; found `example-org/hidden`; none for hidden after its config becomes unreadable; found widgets despite the unreadable root; and malformed params `{}` refused for missing `owner`. A separate fixture preserves every existing file's bytes and generations.
- **`enumerate.json`**: an unfiltered `{}` request returning two projects in one workspace, with names for mapping project ids to dashboard labels.
- **`enumerate-file-ids.json`**: an unfiltered `{}` request with a workspace root at `/fixture/workspace` and one project with two bound, approved roots: a Git checkout and a plain folder. The workspace and both root records carry `fileId`.
- **`enumerate-root-keys.json`**: an unfiltered `{}` request with one project, `pj-root-keys`, containing the remote-keyed and label-keyed roots before the ownership change. Both root records carry `rootKey`, `rootKeyMismatch: false`, and normalized `fileId` values.
- **`enumerate-workspace-approval.json`**: an unfiltered `{}` request with three plain workspace folders: one approved after a prompt; one approved, then replaced at the same path, now unapproved; and one never approved. The fixture checks the replacement really has a different `fileId` and normalizes all three served ids.
- **`SHA256SUMS`**: SHA-256 hashes of the nine JSON files, with names relative to this directory.

## SHA-256 hashes

| File | SHA-256 |
| --- | --- |
| `enumerate-file-ids.json` | `5a2a22e64a01632485f5307640eb0f6462fbd4fccd3e3b0bf6833040c115d0d9` |
| `enumerate-root-keys.json` | `6e294e5f434cd8a4710ed7c1a5568c512ae072c3ff4e121aa12532f0ec2362fa` |
| `enumerate-workspace-approval.json` | `fc190ee10b5fe9cc63105c7e5e83598c93393a4e987ae94228b614a1f0f4071a` |
| `enumerate.json` | `89afedb88fa4ddec219f4932df22f26ca8395022c5c1dd399e3e50c9d50b94dd` |
| `resolve-project-id.json` | `4af3d3d6dd6b279146da2e50dd48dd507674f2806f6ac35e8f04b380bc5e901e` |
| `resolve-remote.json` | `e0504720dc0f4a81b532fbe4e0cfa4a43d0fa1b218f703cbc3efca5387e17cba` |
| `resolve-root-keys.json` | `043db5445a2b462935fe47f31f23c88ec89c61c6a8c1265a3a52d266e5632530` |
| `resolve-root-records.json` | `5eed8037c03eacca74ed64e7701c849af6e0a394f2743ba31bc7958eeaa5af89` |
| `resolve.json` | `a15d8e09bf4e5ee852097ee423c33e5feca8bff205797c01394d8667a9596bce` |

## Reproduce and verify

From the repository root, regenerate the vector files from the real handler with:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked served_vectors::project_ -- --nocapture
```

Refresh the `project-resolve-v1` manifest from the repository root with:

```sh
python3 - <<'PY'
import hashlib
from pathlib import Path
root = Path('test-vectors/project-resolve-v1')
names = ['enumerate-file-ids.json', 'enumerate-root-keys.json', 'enumerate-workspace-approval.json', 'enumerate.json', 'resolve-project-id.json', 'resolve-remote.json', 'resolve-root-keys.json', 'resolve-root-records.json', 'resolve.json']
root.joinpath('SHA256SUMS').write_text(''.join(
    f'{hashlib.sha256(root.joinpath(name).read_bytes()).hexdigest()}  {name}\n'
    for name in names), encoding='utf-8')
PY
```

Without `ENTO_WRITE_SERVED_VECTORS=1`, the `served_vectors::project_` tests regenerate all nine files from entorhinal's real request handling and compare each file byte for byte. The typed round-trip checks the fields known to the published `cortexkit-project-identity` crate. Its reader accepts the workspace approval fixture but does not retain the new field yet. These tests also run under nextest:

```sh
cargo nextest run --workspace --all-targets --locked -E 'test(served_vectors::project_)'
```
