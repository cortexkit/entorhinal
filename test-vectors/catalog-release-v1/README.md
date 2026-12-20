# Catalog release v1

These are management replies recorded from the asynchronous handlers with a
fake operator confirmer, vault and registry. `preview.json` lists three checked
packages in name order, independent of their folder names. Its `release_digest`
is the lowercase SHA-256 of the `packages` array serialized with the JSON
Canonicalization Scheme (RFC 8785).

`publish.json` shows the first reply and an identical retry. The registry creates
one version, refuses another upload, and returns an authenticated identical
version for the third. The retry uploads only the refused package, keeping the
other outcomes unchanged and using the first call's signatures and approval.

`paired-desktop.json` and `paired-phone.json` show preview, publication and
an identical repeat after success from each device. Only the first publish
prompts on the asking device and signs and uploads the packages. The release
folder is on the computer receiving the call; the examples replace its
temporary path with `/path/on/receiving-computer/release`.

`paired-refusals.json` shows a missing scope publisher key (no prompt), a
declined prompt (no signatures or uploads), and preview and publish refused
on unpaired and claimed routes.

| Sample | Replies |
| --- | --- |
| `app-commands.json` | Preview shows the registry's label for a declared app command and refuses a declaration that repeats a key using an escaped spelling. |
| `preview-persona.json` | Preview of prefrontal's recorded persona release folder under `@fixture`. |
| `preview-expect-match.json` | The same persona preview with matching manifest JSON and prompt SHA-256; the reply adds `expect_matched: true`. |
| `preview-expect-match-paired-desktop.json` | The matching persona preview requested by a paired Desktop device; the reply is identical to the Direct reply. |
| `preview-expect-changed-prompt.json` | The folder's prompt bytes differ from the expected SHA-256. |
| `preview-expect-changed-setting.json` | The expected manifest JSON has a different `title`. |
| `preview-expect-extra-file.json` | The folder contains `EXTRA.md`, which was not reviewed. |
| `preview-expect-duplicate-key.json` | The folder's manifest repeats `title`; invalid JSON counts as changed. |
| `preview-package-folder-refused.json` | Preview refuses a package folder passed in place of its containing release folder. |
| `publish-refused.json` | In two independent releases the registry explicitly refuses an upload. `version_exists` and `kind_retired` mean this upload was not stored. |
| `publish-timeout.json` | `registry_timeout` means the upload outcome is unknown, even though its status is `refused`. An identical retry with the same request key returns `already_published` for that package and leaves the confirmed package unchanged without uploading it again. |

Regenerate the samples with:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- publish_release_partial_upload_resumes_and_records_served_vectors
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- publish_release_from_paired_
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_publish_release_app_commands_refuses_malformed_before_signing
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- publish_release_outcome_samples_
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- publish_release_persona_folder_served_vectors
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_preview_release_expect_served_vectors
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_preview_release_expect_checks_paths_and_json_on_paired_routes
```

Refresh `SHA256SUMS` after inspecting any wire changes.
