# Project folder jobs v1

Requests, replies, and watch frames recorded through `ProjectsHandler` on a
Direct route. The tests use a scratch workspace and local Git fixtures; Git
never contacts an external server. The GitHub cases use a fake vault, not the
production installation-token provider. The published
samples replace the scratch workspace path and path-derived project ID with
placeholders. The generic clone error keeps the served reason but replaces
Git's version-dependent diagnostic line.

Regenerate from the repository root:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- project_folder
cd test-vectors/project-folder-v1
shasum -a 256 *.json > SHA256SUMS
```
