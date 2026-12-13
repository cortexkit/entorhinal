# Project and workspace computers (v1 and v1.1)

These records contain the actual `project.computers {}` management replies.
The generation is local to the serving registry. A recorded folder does not
authorize access to it, and neither its path nor approval is returned.

v1.1 added `thisComputer`, the serving daemon's machine ID, omitted when
unknown. It also added `project.computers_watch {}`. The watch sends cursor-only
`resync` notices: the reply may have changed, so re-read `project.computers`.

| v1 (preserved) | v1.1 | Fixture |
|---|---|---|
| [fleet.json](fleet.json) | [fleet-v1.1.json](fleet-v1.1.json) | Two current computers share a keyed project, one also has an unkeyed folder, and the unnamed computer has no `name` field. A second project has only an unkeyed folder. One workspace has one computer and another has two. A registered project with no rows and a removed computer with retained rows are absent. |
| [old-member.json](old-member.json) | [old-member-v1.1.json](old-member-v1.1.json) | One member's signed node advertisement lacks `folder_presence.set`. The reconciler does not write any facts yet, so the project and workspace lists are empty. |
| [sharing-disabled.json](sharing-disabled.json) | [sharing-disabled-v1.1.json](sharing-disabled-v1.1.json) | One local unkeyed folder, with its fact recorded in the local journal. |
| — | [watch-v1.1.json](watch-v1.1.json) | Initial cursor with `seq: 0`, then the cursor after the local folder's presence is recorded. |

Regenerate v1.1 from the workspace root, then refresh [SHA256SUMS](SHA256SUMS):

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- project_computers
(cd test-vectors/project-computers-v1 && shasum -a 256 *.json > SHA256SUMS)
```
