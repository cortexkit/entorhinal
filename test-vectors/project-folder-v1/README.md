# Project folder jobs v1

Requests, replies, and watch frames recorded through `ProjectsHandler` on a
Direct route. The tests use a scratch workspace and local Git fixtures; Git
never contacts an external server. The GitHub cases use a fake vault. Progress
counts are optional and left out of the recordings because Git doesn't always
report them. The generic clone error keeps the served reason but replaces Git's
version-dependent diagnostic line.

`existing-project.json` covers the existing-project form of
`project.folder_add`, which carries `project` instead of `workspace_id`: an
empty folder recreated as a root of the already-registered project, resolved
back to that project, plus the unknown-project and different-folder
refusals. The existing-project form creates the checkout of a project whose
root key the registry already records, e.g. a project from another computer;
a different folder (another root key) refuses `root_key_conflict`.

Regenerate from the repository root:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- project_folder
cd test-vectors/project-folder-v1
shasum -a 256 *.json > SHA256SUMS
```
