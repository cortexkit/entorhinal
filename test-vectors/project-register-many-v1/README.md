# Register many projects after one confirmation

A Fonso is your long-lived AI partner.

These are real module handler responses to `project.register_many`, which
creates new workspaces and registers projects after one Verify it's you. In
every reply, `workspaces` stays in the exact index order of `newWorkspaces` and
`projects` stays in the exact index order of `projects` (one row per request
entry, 1-to-1). Each
record has the `request` parameters, the `prompts` the call caused and the
`reply` bytes. A prompt whose `operation` is null always asks on the calling
route. The daemon may skip a prompt with a named `operation` for a trusted local
Alfonso Desktop.

- `mixed-batch.json`: a created workspace, a workspace that already exists, a
  registered project, one refusal each for a missing folder, a folder another
  project owns and a workspace the batch could not create, and a project
  registered after those refusals. The same request then returns the same reply
  with no prompt.
- `declined.json`, `timed-out.json`: the whole call refuses and creates nothing.
  The same `requestKey` asks again.
- `request-key-reused.json`: a finished batch's `requestKey` with different
  entries refuses without a prompt.
- `paired-desktop.json`: a paired Alfonso Desktop confirms on the asking
  computer. Paired phones and flow routes are refused.

The first `/fixture` path segment stands for the test's temporary folder.

Regenerate from the workspace root on Linux, then refresh [SHA256SUMS](SHA256SUMS):

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- served_vectors::register_many
(cd test-vectors/project-register-many-v1 && sha256sum *.json > SHA256SUMS)
```
